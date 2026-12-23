# The workers' identity: GKE Workload Identity, so no key for the bucket exists anywhere.
resource "google_service_account" "worker" {
  project      = var.project
  account_id   = var.name
  display_name = "Tessera VPC worker (${join(",", var.connection_ids)})"
}

resource "google_storage_bucket_iam_member" "read" {
  bucket = var.bucket
  role   = "roles/storage.objectViewer"
  member = "serviceAccount:${google_service_account.worker.email}"
}

resource "google_storage_bucket_iam_member" "write_root" {
  bucket = var.bucket
  role   = "roles/storage.objectUser"
  member = "serviceAccount:${google_service_account.worker.email}"
  condition {
    title      = "tessera-root-only"
    expression = "resource.name.startsWith(\"projects/_/buckets/${var.bucket}/objects/${var.tessera_root}/\")"
  }
}

resource "google_service_account_iam_member" "workload_identity" {
  service_account_id = google_service_account.worker.name
  role               = "roles/iam.workloadIdentityUser"
  member             = "serviceAccount:${var.project}.svc.id.goog[${var.namespace}/${var.kubernetes_service_account}]"
}

# The pool's mTLS key, in this project's Secret Manager (synced into the chart's secret).
resource "google_secret_manager_secret" "pool_key" {
  project   = var.project
  secret_id = "${var.name}-pool-key"
  replication {
    auto {}
  }
}

resource "google_secret_manager_secret_version" "pool_key" {
  secret      = google_secret_manager_secret.pool_key.id
  secret_data = var.pool_key_pem
}

resource "google_secret_manager_secret_iam_member" "pool_key" {
  project   = var.project
  secret_id = google_secret_manager_secret.pool_key.secret_id
  role      = "roles/secretmanager.secretAccessor"
  member    = "serviceAccount:${google_service_account.worker.email}"
}
