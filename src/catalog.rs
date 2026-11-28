use crate::buffer::BufferPoolManager;
use crate::disk::{PageId, PAGE_SIZE};
use crate::parser::ColumnDef;
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex};

const CATALOG_MAGIC: &[u8; 6] = b"RDBCAT";
const CATALOG_VERSION: u16 = 2;
const CATALOG_HEADER_LEN: usize = 8;

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct TableMeta {
    pub name: String,
    pub columns: Vec<ColumnDef>,
    pub heap_first_page_id: PageId,
    pub heap_last_page_id: PageId,
    pub index_root_page_id: PageId,
    pub next_row_id: i64,
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq)]
pub struct IndexMeta {
    pub name: String,
    pub table: String,
    pub column: String,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
struct LegacyCatalogData {
    pub tables: Vec<TableMeta>,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct CatalogData {
    pub tables: Vec<TableMeta>,
    pub indexes: Vec<IndexMeta>,
}

fn encode_catalog(data: &CatalogData) -> Result<[u8; PAGE_SIZE], String> {
    let serialized =
        bincode::serialize(data).map_err(|e| format!("Failed to serialize catalog: {}", e))?;
    let total_len = CATALOG_HEADER_LEN + serialized.len();
    if total_len > PAGE_SIZE {
        return Err(format!(
            "Catalog data ({} bytes) exceeds page size ({} bytes)",
            total_len, PAGE_SIZE
        ));
    }
    let mut buffer = [0u8; PAGE_SIZE];
    buffer[..6].copy_from_slice(CATALOG_MAGIC);
    buffer[6..8].copy_from_slice(&CATALOG_VERSION.to_le_bytes());
    buffer[CATALOG_HEADER_LEN..total_len].copy_from_slice(&serialized);
    Ok(buffer)
}

fn decode_catalog(buffer: &[u8; PAGE_SIZE]) -> Result<CatalogData, String> {
    if &buffer[..6] == CATALOG_MAGIC {
        let version = u16::from_le_bytes([buffer[6], buffer[7]]);
        if version != CATALOG_VERSION {
            return Err(format!("Unsupported catalog version: {}", version));
        }
        return bincode::deserialize(&buffer[CATALOG_HEADER_LEN..])
            .map_err(|e| format!("Corrupted v{} catalog on page 0: {}", version, e));
    }

    // Legacy v1 catalog format had no header and stored only `tables: Vec<TableMeta>`.
    let legacy: LegacyCatalogData = bincode::deserialize(buffer).map_err(|e| {
        format!(
            "Invalid or corrupted database catalog on page 0 (is this a valid rustdb .db file?): {}",
            e
        )
    })?;
    Ok(CatalogData {
        tables: legacy.tables,
        indexes: Vec::new(),
    })
}

pub struct Catalog {
    buffer_pool: Arc<Mutex<BufferPoolManager>>,
    catalog_page_id: PageId,
    data: CatalogData,
}

impl Catalog {
    /// Create a new catalog for a fresh database.
    /// Allocates page 0, writes an empty catalog, and returns the Catalog.
    pub fn create(buffer_pool: Arc<Mutex<BufferPoolManager>>) -> Self {
        let data = CatalogData {
            tables: Vec::new(),
            indexes: Vec::new(),
        };
        let encoded = encode_catalog(&data).expect("Empty catalog exceeds page size");

        {
            let mut bpm = buffer_pool.lock().unwrap();
            let page = bpm.new_page().expect("IO error allocating catalog page")
                .expect("Buffer pool is full, cannot allocate catalog page");
            let page_id = page.id;
            page.data = encoded;
            bpm.unpin_page(page_id, true);
            bpm.flush_page(page_id).expect("Failed to flush catalog page");
        }

        Catalog {
            buffer_pool,
            catalog_page_id: 0,
            data,
        }
    }

    /// Load an existing catalog from page 0.
    pub fn load(buffer_pool: Arc<Mutex<BufferPoolManager>>) -> Result<Self, String> {
        let data = {
            let mut bpm = buffer_pool.lock().unwrap();
            let page = bpm
                .fetch_page(0)
                .map_err(|e| format!("IO error reading catalog page: {}", e))?
                .ok_or_else(|| "Buffer pool is full, cannot fetch catalog page".to_string())?;
            let decoded = decode_catalog(&page.data);
            bpm.unpin_page(0, false);
            decoded?
        };

        Ok(Catalog {
            buffer_pool,
            catalog_page_id: 0,
            data,
        })
    }

    /// Update catalog data on page 0 inside the buffer pool without flushing immediately.
    pub fn save_in_pool(&self) -> Result<(), String> {
        let encoded = encode_catalog(&self.data)?;

        let mut bpm = self.buffer_pool.lock().unwrap();
        let page = bpm
            .fetch_page(self.catalog_page_id)
            .map_err(|e| format!("IO error writing catalog page: {}", e))?
            .ok_or_else(|| "Buffer pool is full, cannot fetch catalog page".to_string())?;
        page.data = encoded;
        bpm.unpin_page(self.catalog_page_id, true);
        Ok(())
    }

    /// Serialize and write the catalog data to page 0, flushing immediately.
    pub fn save(&self) -> Result<(), String> {
        self.save_in_pool()?;
        let mut bpm = self.buffer_pool.lock().unwrap();
        bpm.flush_page(self.catalog_page_id)
            .map_err(|e| format!("Failed to flush catalog page: {}", e))?;
        Ok(())
    }

    /// Add a table to the catalog. Returns error if a table with the same name exists.
    pub fn add_table(&mut self, meta: TableMeta) -> Result<(), String> {
        if self.data.tables.iter().any(|t| t.name == meta.name) {
            return Err(format!("Table '{}' already exists", meta.name));
        }
        self.data.tables.push(meta);
        self.save()
    }

    /// Remove a table from the catalog by name. Returns the removed metadata or error.
    pub fn remove_table(&mut self, name: &str) -> Result<TableMeta, String> {
        let idx = self
            .data
            .tables
            .iter()
            .position(|t| t.name == name)
            .ok_or_else(|| format!("Table '{}' not found", name))?;
        let removed = self.data.tables.remove(idx);
        self.save()?;
        Ok(removed)
    }

    /// Add a secondary index to the catalog. Returns error if an index with the same name exists.
    pub fn add_index(&mut self, meta: IndexMeta) -> Result<(), String> {
        if self.data.indexes.iter().any(|i| i.name == meta.name) {
            return Err(format!("Index '{}' already exists", meta.name));
        }
        self.data.indexes.push(meta);
        self.save()
    }

    /// Remove a secondary index from the catalog by name.
    pub fn remove_index(&mut self, name: &str) -> Result<IndexMeta, String> {
        let idx = self
            .data
            .indexes
            .iter()
            .position(|i| i.name == name)
            .ok_or_else(|| format!("Index '{}' not found", name))?;
        let removed = self.data.indexes.remove(idx);
        self.save()?;
        Ok(removed)
    }

    /// Remove all secondary indexes belonging to `table`.
    pub fn remove_indexes_for_table(&mut self, table: &str) -> Result<Vec<IndexMeta>, String> {
        let mut removed = Vec::new();
        let mut kept = Vec::new();
        for idx in self.data.indexes.drain(..) {
            if idx.table == table {
                removed.push(idx);
            } else {
                kept.push(idx);
            }
        }
        self.data.indexes = kept;
        if !removed.is_empty() {
            self.save()?;
        }
        Ok(removed)
    }

    /// Return all persisted secondary index metadata.
    pub fn indexes(&self) -> &[IndexMeta] {
        &self.data.indexes
    }

    /// Find an index by name.
    pub fn get_index(&self, name: &str) -> Option<&IndexMeta> {
        self.data.indexes.iter().find(|i| i.name == name)
    }

    /// Find a table by name (immutable).
    pub fn get_table(&self, name: &str) -> Option<&TableMeta> {
        self.data.tables.iter().find(|t| t.name == name)
    }

    /// Find a table by name (mutable).
    pub fn get_table_mut(&mut self, name: &str) -> Option<&mut TableMeta> {
        self.data.tables.iter_mut().find(|t| t.name == name)
    }

    /// Return the names of all tables.
    pub fn table_names(&self) -> Vec<String> {
        self.data.tables.iter().map(|t| t.name.clone()).collect()
    }

    /// Return the number of tables in the catalog.
    pub fn table_count(&self) -> usize {
        self.data.tables.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::disk::DiskManager;
    use crate::parser::DataType;
    use tempfile::NamedTempFile;

    fn make_buffer_pool() -> (NamedTempFile, Arc<Mutex<BufferPoolManager>>) {
        let temp_file = NamedTempFile::new().unwrap();
        let dm = DiskManager::new(temp_file.path()).unwrap();
        let bpm = Arc::new(Mutex::new(BufferPoolManager::new(10, dm)));
        (temp_file, bpm)
    }

    fn sample_columns() -> Vec<ColumnDef> {
        vec![
            ColumnDef {
                name: "id".to_string(),
                data_type: DataType::Int,
            },
            ColumnDef {
                name: "name".to_string(),
                data_type: DataType::Text,
            },
        ]
    }

    fn sample_table_meta(name: &str) -> TableMeta {
        TableMeta {
            name: name.to_string(),
            columns: sample_columns(),
            heap_first_page_id: 1,
            heap_last_page_id: 1,
            index_root_page_id: 0,
            next_row_id: 0,
        }
    }

    #[test]
    fn test_catalog_create_and_load() {
        let (temp_file, bpm) = make_buffer_pool();

        // Create a catalog and add a table.
        {
            let mut catalog = Catalog::create(Arc::clone(&bpm));
            catalog.add_table(sample_table_meta("users")).unwrap();
            assert_eq!(catalog.table_count(), 1);
            assert_eq!(catalog.get_table("users").unwrap().name, "users");
        }

        // Flush any remaining dirty pages so the data is on disk.
        {
            let mut bpm_guard = bpm.lock().unwrap();
            bpm_guard.flush_all_pages().unwrap();
        }

        // Load the catalog from a fresh buffer pool backed by the same file.
        let dm2 = DiskManager::new(temp_file.path()).unwrap();
        let bpm2 = Arc::new(Mutex::new(BufferPoolManager::new(10, dm2)));
        let catalog2 = Catalog::load(bpm2).unwrap();

        assert_eq!(catalog2.table_count(), 1);
        let table = catalog2.get_table("users").unwrap();
        assert_eq!(table.name, "users");
        assert_eq!(table.columns.len(), 2);
        assert_eq!(table.columns[0].name, "id");
    }

    #[test]
    fn test_catalog_remove_table() {
        let (_temp_file, bpm) = make_buffer_pool();

        let mut catalog = Catalog::create(Arc::clone(&bpm));
        catalog.add_table(sample_table_meta("users")).unwrap();
        catalog.add_table(sample_table_meta("orders")).unwrap();
        assert_eq!(catalog.table_count(), 2);

        let removed = catalog.remove_table("users").unwrap();
        assert_eq!(removed.name, "users");
        assert_eq!(catalog.table_count(), 1);
        assert!(catalog.get_table("users").is_none());
        assert!(catalog.get_table("orders").is_some());

        // Removing a non-existent table should error.
        let err = catalog.remove_table("users").unwrap_err();
        assert!(err.contains("not found"));
    }

    #[test]
    fn test_catalog_duplicate_table() {
        let (_temp_file, bpm) = make_buffer_pool();

        let mut catalog = Catalog::create(Arc::clone(&bpm));
        catalog.add_table(sample_table_meta("users")).unwrap();

        let err = catalog.add_table(sample_table_meta("users")).unwrap_err();
        assert!(err.contains("already exists"));
        assert_eq!(catalog.table_count(), 1);
    }

    #[test]
    fn test_catalog_index_persistence_and_removal() {
        let (temp_file, bpm) = make_buffer_pool();

        {
            let mut catalog = Catalog::create(Arc::clone(&bpm));
            catalog.add_table(sample_table_meta("users")).unwrap();
            catalog
                .add_index(IndexMeta {
                    name: "idx_name".to_string(),
                    table: "users".to_string(),
                    column: "name".to_string(),
                })
                .unwrap();
            assert_eq!(catalog.indexes().len(), 1);
        }

        let dm2 = DiskManager::new(temp_file.path()).unwrap();
        let bpm2 = Arc::new(Mutex::new(BufferPoolManager::new(10, dm2)));
        let mut catalog2 = Catalog::load(bpm2.clone()).unwrap();
        assert_eq!(catalog2.indexes().len(), 1);
        assert_eq!(catalog2.indexes()[0].name, "idx_name");
        assert_eq!(catalog2.indexes()[0].table, "users");
        assert_eq!(catalog2.indexes()[0].column, "name");

        catalog2.remove_index("idx_name").unwrap();
        assert!(catalog2.indexes().is_empty());

        let dm3 = DiskManager::new(temp_file.path()).unwrap();
        let bpm3 = Arc::new(Mutex::new(BufferPoolManager::new(10, dm3)));
        let catalog3 = Catalog::load(bpm3).unwrap();
        assert!(catalog3.indexes().is_empty());
    }

    #[test]
    fn test_catalog_legacy_v1_migration() {
        let (temp_file, bpm) = make_buffer_pool();

        // Simulate a legacy v1 page 0 without magic header.
        {
            let legacy = LegacyCatalogData {
                tables: vec![sample_table_meta("legacy_tbl")],
            };
            let serialized = bincode::serialize(&legacy).unwrap();
            let mut raw = [0u8; PAGE_SIZE];
            raw[..serialized.len()].copy_from_slice(&serialized);

            let mut bpm_guard = bpm.lock().unwrap();
            let page = bpm_guard.new_page().unwrap().unwrap();
            assert_eq!(page.id, 0);
            page.data = raw;
            bpm_guard.unpin_page(0, true);
            bpm_guard.flush_page(0).unwrap();
        }

        let dm2 = DiskManager::new(temp_file.path()).unwrap();
        let bpm2 = Arc::new(Mutex::new(BufferPoolManager::new(10, dm2)));
        let mut catalog = Catalog::load(bpm2).unwrap();
        assert_eq!(catalog.table_count(), 1);
        assert!(catalog.get_table("legacy_tbl").is_some());
        assert!(catalog.indexes().is_empty());

        // Saving upgrades page 0 to v2 format and persists new indexes.
        catalog
            .add_index(IndexMeta {
                name: "idx_id".to_string(),
                table: "legacy_tbl".to_string(),
                column: "id".to_string(),
            })
            .unwrap();

        let dm3 = DiskManager::new(temp_file.path()).unwrap();
        let bpm3 = Arc::new(Mutex::new(BufferPoolManager::new(10, dm3)));
        let catalog3 = Catalog::load(bpm3).unwrap();
        assert_eq!(catalog3.table_count(), 1);
        assert_eq!(catalog3.indexes().len(), 1);
    }

    #[test]
    fn test_catalog_rejects_corrupt_data() {
        let (temp_file, bpm) = make_buffer_pool();
        {
            let mut bpm_guard = bpm.lock().unwrap();
            let page = bpm_guard.new_page().unwrap().unwrap();
            let json_bytes = br#"{"tables":{}}"#;
            page.data[..json_bytes.len()].copy_from_slice(json_bytes);
            bpm_guard.unpin_page(0, true);
            bpm_guard.flush_page(0).unwrap();
        }

        let dm2 = DiskManager::new(temp_file.path()).unwrap();
        let bpm2 = Arc::new(Mutex::new(BufferPoolManager::new(10, dm2)));
        let err = Catalog::load(bpm2).err().unwrap();
        assert!(err.contains("catalog"));
    }
}
