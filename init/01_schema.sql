-- 源库固定结构：制品目录（只允许对这四张固定列做增/改/删，不允许 DDL）
CREATE TABLE IF NOT EXISTS artifacts (
    artifact_no  INTEGER PRIMARY KEY,
    service_name TEXT    NOT NULL,
    version      TEXT    NOT NULL,
    sha256       TEXT    NOT NULL
);

-- 仅在空表时写入示例数据，重启不会重复播种
INSERT INTO artifacts (artifact_no, service_name, version, sha256)
SELECT v.artifact_no, v.service_name, v.version, v.sha256
FROM (VALUES
    (1001, 'billing-gateway', '1.4.2', 'a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f90'),
    (1002, 'risk-engine',      '2.7.0', '0f1e2d3c4b5a69788796a5b4c3d2e1f009182736455463728190aabbccddeeff'),
    (1003, 'notify-hub',       '0.9.3', 'ffeeddccbbaa9988776655443322110099887766554433221100998877665544')
) AS v(artifact_no, service_name, version, sha256)
WHERE NOT EXISTS (SELECT 1 FROM artifacts);

-- 部署回执：网页录入后先在源库事务内持久化（即使响应丢失，源库记录仍在），
-- 再由同一条逻辑复制流按源事务提交顺序捕获到本地，核对结论以回执提交时刻的
-- 目录为准、落盘后不可变。deployment_no 唯一保证同号重试幂等、异内容冲突。
CREATE TABLE IF NOT EXISTS deployment_receipts (
    deployment_no TEXT    PRIMARY KEY,
    artifact_no   INTEGER NOT NULL,
    actual_sha256 TEXT    NOT NULL,
    submitted_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
