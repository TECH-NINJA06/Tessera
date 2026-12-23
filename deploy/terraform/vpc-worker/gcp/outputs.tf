output "service_account_email" {
  description = "Set as serviceAccount.annotations iam.gke.io/gcp-service-account in the Helm values."
  value       = google_service_account.worker.email
}
