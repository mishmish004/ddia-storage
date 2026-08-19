pub trait KvStore {
    fn set(&mut self, key: &[u8], value: &[u8]) -> std::io::Result<()>;
    fn get(&self, key: &[u8]) -> std::io::Result<Option<Vec<u8>>>;

    /*
    you get back a Result wrapping an Option wrapping owned bytes — three layers, each meaning something:
    Result — did the disk operation succeed or fault?
    Option — if it succeeded, was the key present or absent?
    Vec<u8> — if present, here are its owned bytes.

    get takes &self, not &mut self. A read is not supposed to mutate the store, and
    saying so in the type is what lets N threads read at once behind an RwLock.
    It does cost you something: an engine that wants to mutate on read (a block cache,
    a bloom filter counter) now needs interior mutability - a Mutex or an atomic around
    just that piece - instead of taking the whole store exclusively. That is the correct
    trade. The read path is the hot path.
     */
    fn delete(&mut self, key: &[u8]) -> std::io::Result<()>;
}
pub fn run_suite<T: KvStore>(store: &mut T) {
    //We refer the keys as "k1", "k2", etc.. and values as "v1", "v2", etc..
    /*
    The KvStore trait takes (key: &[u8]) and (value: &[u8]) as raw bytes and not text.
    The reason we cannot pass set("k1", "v1") is simply because, the &str is not &[u8].
    when we append b"k1", the &str is converted into an array sized 2 of u8. (ie, [&u8; 2]) -> Here the 2 is basically denoting a 2 membered array (the array consists of 2 members 'k' and '1' as hex-ascii values)

    The deeper reason, the trait took bytes at all: keys and values in a storage engine are opaque blobs, They might be a UTF-8 text but they might be a serialized struct, a JPEG or an arbitrary binary.
    If we kept the type as &str it would force valid UTF-8 and reject the rest, &[u8] accepts anything.


     */
    assert_eq!(store.get(b"missing").unwrap(), None);
    //This suite models Missing values as none and NOT an Error

    store.set(b"k1", b"v1").unwrap();
    //simulating a store
    assert_eq!(store.get(b"k1").unwrap(), Some(b"v1".to_vec()));
    //checking if a stale value is returned

    store.set(b"k2", b"hello").unwrap();
    store.delete(b"k2").unwrap();
    assert_eq!(store.get(b"k2").unwrap(), None);
    //delete if get is None

    store.delete(b"never-existed").unwrap();
    //delete is idempotent-deleting an absent key is Ok, not an error

    let weird_key = &[0u8, 1, 2, 255, 254];
    let weird_val = &[0u8, 0, 0, 42];
    store.set(weird_key, weird_val).unwrap();
    assert_eq!(store.get(weird_key).unwrap(), Some(weird_val.to_vec()));

    store.set(b"empty", b"").unwrap();
    assert_eq!(store.get(b"empty").unwrap(), Some(Vec::new()));

    for i in 0..1000u32 {
        let k = format!("key{i}");
        let v = format!("val{i}");
        store.set(k.as_bytes(), v.as_bytes()).unwrap();
    }
    for i in 0..1000u32 {
        let k = format!("key{i}");
        let v = format!("val{i}");
        assert_eq!(store.get(k.as_bytes()).unwrap(), Some(v.into_bytes()));
    }
}
