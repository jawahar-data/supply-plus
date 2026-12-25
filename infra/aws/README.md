# AWS S3 Integration Templates (Phase 8)

> **Cost safety:** Phase 8 is tested 100% locally using **MinIO** (`docker compose --profile minio`).
> Do **not** provision paid AWS resources unless you explicitly decide to enable AWS S3.

## Included Templates
- **`iam-least-privilege-policy.json`**: Grants only `ListBucket` (prefix-scoped), `GetBucketLocation`, `PutObject`, `GetObject`, and multipart cleanup under `${S3_BUCKET}/${S3_PREFIX}/{bronze,silver,_manifests}/*`. No `s3:*`, no `DeleteObject`, no `DeleteBucket`.
- **`s3-lifecycle-policy.json`**:
  - `supplypulse/bronze/`: Standard → Standard-IA (30d) → Glacier IR (90d) → Deep Archive (365d)
  - `supplypulse/silver/`: Standard → Standard-IA (60d) → Glacier (180d)
  - `supplypulse/_manifests/`: expire after 365d
  - Abort incomplete multipart uploads after 7d on all prefixes

## Switching from MinIO to AWS S3 (When You Are Ready)
Update **only** environment variables (zero code changes required):

```bash
STORAGE_BACKEND=s3
S3_BUCKET=<your-private-bucket-name>
S3_PREFIX=supplypulse
AWS_REGION=ap-south-1
# Leave S3_ENDPOINT_URL empty for real AWS S3
# Provide credentials via IAM role, AWS SSO/profile, or AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY env vars
```

### Checklist Before Enabling AWS S3
1. Create a **private** S3 bucket with Block Public Access enabled and SSE-S3 (`AES256`) or KMS encryption.
2. Enable S3 Versioning (recommended for Bronze audit recovery).
3. Attach `iam-least-privilege-policy.json` (replace `${S3_BUCKET}` and `${S3_PREFIX}`).
4. Apply `s3-lifecycle-policy.json`:
   ```bash
   aws s3api put-bucket-lifecycle-configuration \
     --bucket <your-private-bucket-name> \
     --lifecycle-configuration file://infra/aws/s3-lifecycle-policy.json
   ```
5. Verify with `python -m processing.s3_archiver --verify-only` after your first archive run.
