# Retention policy (PROPOSED — collective validation required)

Durations below are **academic proposals**, not automated jobs. **No deletions in this session.**

| Asset class | Proposed retention | Notes |
| --- | --- | --- |
| Source Excel | Project duration + 30 days | Keep checksum evidence |
| Bronze / Silver / Gold historical | Project duration | Append-only Delta; erasure is hard |
| Quarantine | Project duration | Useful for quality demos |
| Kafka topics / Connect offsets | Short (7–14 days) if ephemeral demo cluster | Depends on volume policy |
| Checkpoints | Align with stream demos | Losing them forces rebuild |
| Logs | 14–30 days | Scrub secrets |
| Analytics cube / predictions / models | Project duration | Keep run_id folders under `data/tmp/` selectively |
| Reports (`reports/**`) | Project duration | Versioned metrics protected |
| Catalog metadata | Project duration | Small JSON |

## Right to erasure — Delta limits

Delta Lake versions, vacuum retention, Parquet files, backups, and Kafka replays mean **deleting one customer_id everywhere is not guaranteed** by a single SQL delete. Any erasure procedure must address:

1. Current table version  
2. Historical Delta versions / time travel  
3. Downstream cubes and BI rows by `run_id`  
4. Backups and teammate copies  

Until such a procedure is designed and approved, **do not promise exhaustive erasure**.
