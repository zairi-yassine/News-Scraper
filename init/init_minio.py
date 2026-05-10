from minio import Minio

client = Minio(
    "localhost:9000",
    access_key="admin",
    secret_key="password123",
    secure=False
)

buckets = ["bronze", "silver", "gold"]

for bucket in buckets:
    if not client.bucket_exists(bucket):
        client.make_bucket(bucket)
        print(f"Bucket '{bucket}' créé.")
    else:
        print(f"Bucket '{bucket}' existe déjà.")