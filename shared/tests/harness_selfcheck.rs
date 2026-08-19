use std::collections::HashMap;
use shared::{KvStore, run_suite};

#[derive(Default)]
struct MemStore(HashMap<Vec<u8>, Vec<u8>>);

impl KvStore for MemStore {
    fn set(&mut self, key: &[u8], value: &[u8]) -> std::io::Result<()> {
        self.0.insert(key.to_vec(), value.to_vec());
        Ok(())
    }
    fn get(&self, key: &[u8]) -> std::io::Result<Option<Vec<u8>>> {
        Ok(self.0.get(key).cloned())
    }
    fn delete(&mut self, key: &[u8]) -> std::io::Result<()> {
        self.0.remove(key);
        Ok(())
    }
}

#[test]
fn suite_is_sound() {
    let mut store = MemStore::default();
    run_suite(&mut store);
}
