#!/usr/bin/env bash
# Crée la ConfigMap s3-config et le Secret s3-credentials (repris du lab 03.object-storage/lab-2-s3.md).
# Les identifiants Onyxia sont temporaires : relancer ce script avant chaque exécution du Job.
set -euo pipefail

S3_ENDPOINT_URL=$(aws configure get endpoint_url --profile 'default' || echo "https://$AWS_S3_ENDPOINT")
LAB_BUCKET_NAME="$KUBERNETES_NAMESPACE"

kubectl delete configmap s3-config --ignore-not-found
kubectl delete secret s3-credentials --ignore-not-found

kubectl create configmap s3-config \
  --from-literal=AWS_ENDPOINT_URL="$S3_ENDPOINT_URL" \
  --from-literal=AWS_DEFAULT_REGION="$(aws configure get region --profile 'default')" \
  --from-literal=LAB_BUCKET_NAME="$LAB_BUCKET_NAME"

# Les identifiants passent par un fichier temporaire et ne sont jamais affichés
aws configure export-credentials --profile 'default' --format env-no-export \
  | grep -E '^AWS_(ACCESS_KEY_ID|SECRET_ACCESS_KEY|SESSION_TOKEN)=' > s3.env
kubectl create secret generic s3-credentials --from-env-file=s3.env
rm s3.env
