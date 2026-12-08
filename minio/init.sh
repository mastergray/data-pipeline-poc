#!/bin/sh
set -eu
s3() {
    aws --endpoint-url http://minio:9000 s3api "$@" --bucket lake
}
if ! s3 head-bucket >/dev/null 2>&1; then
    s3 create-bucket
fi
s3 put-bucket-versioning --versioning-configuration Status=Enabled
s3 put-bucket-lifecycle-configuration --lifecycle-configuration file:///lifecycle.json
