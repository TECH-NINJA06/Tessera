output "task_role_arn" {
  description = "The identity the workers use for the bucket (no keys exist)."
  value       = aws_iam_role.task.arn
}

output "security_group_id" {
  value = aws_security_group.worker.id
}

output "service_name" {
  value = aws_ecs_service.worker.name
}
