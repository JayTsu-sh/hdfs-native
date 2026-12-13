use hdfs_native::{Client, ClientBuilder, HdfsError};

fn guarded_client(anchor: &str, pool: &str) -> hdfs_native::Result<Client> {
    let dir = std::env::var("LAB_HDFS_CONFIG_DIR").expect("Hadoop configuration directory");
    let principal = std::env::var("LAB_HDFS_ADMIN_USER").expect("lab Kerberos principal");
    let keytab = std::env::var("LAB_HDFS_KEYTAB").expect("lab keytab path");
    ClientBuilder::new()
        .with_url("hdfs://hdfscluster")
        .with_config_dir(dir)
        .with_kerberos_principal(principal)
        .with_kerberos_keytab(keytab)
        .with_config([
            ("hdfs-native.namespace.anchor", anchor),
            ("hdfs-native.namespace.block-pool-id", pool),
            ("dfs.client.failover.max.attempts", "1"),
        ])
        .build()
}

#[tokio::test]
#[ignore = "requires the isolated Kerberos lab and an administrator-owned namespace anchor"]
async fn namespace_guard_refuses_delete_without_identity() -> hdfs_native::Result<()> {
    let anchor = std::env::var("LAB_HDFS_NAMESPACE_ANCHOR").expect("identity file path");
    let pool =
        std::env::var("LAB_HDFS_BLOCK_POOL_ID").expect("independently recorded block pool ID");
    let base = std::env::var("LAB_HDFS_BASE_PATH").expect("dedicated lab base path");
    assert_eq!(base, "/tmp/terrasync-nightly/terrasync-lab-ci");
    let scope = format!("{base}/namespace-guard-{}", uuid::Uuid::new_v4());
    let verified = guarded_client(&anchor, &pool)?;
    let wrong = guarded_client(&anchor, "BP-wrong-lab-pool")?;
    let missing = guarded_client(&format!("{scope}/absent-anchor"), &pool)?;
    verified.mkdirs(&scope, 0o700, false).await?;
    let test = async {
        let wrong_result = wrong.delete(&scope, true).await;
        let missing_result = missing.delete(&scope, true).await;
        verified.get_file_info(&scope).await?;
        Ok::<_, HdfsError>((wrong_result, missing_result))
    }
    .await;
    assert!(verified.delete(&scope, true).await?);
    let (wrong_result, missing_result) = test?;
    assert!(
        matches!(
            wrong_result,
            Err(HdfsError::NamespaceIdentity("block pool ID differs"))
        ),
        "{wrong_result:?}"
    );
    assert!(
        matches!(missing_result, Err(HdfsError::NamespaceIdentity(_))),
        "{missing_result:?}"
    );
    assert!(!verified.delete(&scope, true).await?);
    Ok(())
}
