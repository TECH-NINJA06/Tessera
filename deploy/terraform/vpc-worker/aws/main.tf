locals {
  read_arns = [for p in var.source_prefixes : "arn:aws:s3:::${var.bucket}/${p}*"]
  root_arn  = "arn:aws:s3:::${var.bucket}/${var.tessera_root}/*"
  list_prefixes = concat([for p in var.source_prefixes : "${p}*"], ["${var.tessera_root}/*"])
  environment = [
    { name = "TESSERA_VPC", value = "true" },
    { name = "TESSERA_VPC_GATEWAY", value = var.gateway },
    { name = "TESSERA_VPC_CA_FILE", value = "/run/tessera/ca.pem" },
    { name = "TESSERA_VPC_CERT_FILE", value = "/run/tessera/worker.pem" },
    { name = "TESSERA_VPC_KEY_FILE", value = "/run/tessera/worker.key" },
    { name = "TESSERA_VPC_SLOTS", value = tostring(var.slots) },
    { name = "TESSERA_VPC_AMBIENT_CREDENTIALS", value = "true" },
    { name = "TESSERA_SCRATCH_DIR", value = "/scratch" },
    { name = "AWS_REGION", value = var.region },
  ]
}

# Storage credentials never leave the account: the task role is the connection's identity.
resource "aws_iam_role" "task" {
  name = "${var.name}-task"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ecs-tasks.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
  tags = { "tessera:connections" = join(",", var.connection_ids) }
}

resource "aws_iam_role_policy" "bucket" {
  name = "${var.name}-bucket"
  role = aws_iam_role.task.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Sid       = "ListOwnPrefixes"
        Effect    = "Allow"
        Action    = ["s3:ListBucket"]
        Resource  = "arn:aws:s3:::${var.bucket}"
        Condition = { StringLike = { "s3:prefix" = local.list_prefixes } }
      },
      {
        Sid      = "ReadSources"
        Effect   = "Allow"
        Action   = ["s3:GetObject", "s3:GetObjectVersion"]
        Resource = concat(local.read_arns, [local.root_arn])
      },
      {
        Sid      = "WriteUnderTesseraRoot"
        Effect   = "Allow"
        Action   = ["s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload"]
        Resource = [local.root_arn]
      },
    ]
  })
}

resource "aws_iam_role" "execution" {
  name = "${var.name}-execution"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "ecs-tasks.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
}

resource "aws_iam_role_policy_attachment" "execution" {
  role       = aws_iam_role.execution.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

resource "aws_iam_role_policy" "execution_secrets" {
  name = "${var.name}-pool-cert"
  role = aws_iam_role.execution.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = ["secretsmanager:GetSecretValue"]
      Resource = [aws_secretsmanager_secret.pool_key.arn]
    }]
  })
}

# The pool's mTLS key: in this account's Secrets Manager, mounted into the task only.
resource "aws_secretsmanager_secret" "pool_key" {
  name                    = "${var.name}/pool-key"
  recovery_window_in_days = 7
}

resource "aws_secretsmanager_secret_version" "pool_key" {
  secret_id     = aws_secretsmanager_secret.pool_key.id
  secret_string = var.pool_key_pem
}

# Egress only: HTTPS to S3 inside AWS and the gateway's port; no ingress rule exists.
resource "aws_security_group" "worker" {
  name        = "${var.name}-worker"
  description = "Tessera VPC workers: outbound only"
  vpc_id      = var.vpc_id

  egress {
    description = "Tessera gateway (mTLS gRPC job channel)"
    from_port   = var.gateway_port
    to_port     = var.gateway_port
    protocol    = "tcp"
    cidr_blocks = var.gateway_cidrs
  }

  egress {
    description     = "S3 through the gateway endpoint"
    from_port       = 443
    to_port         = 443
    protocol        = "tcp"
    prefix_list_ids = [aws_vpc_endpoint.s3.prefix_list_id]
  }
}

resource "aws_vpc_endpoint" "s3" {
  vpc_id            = var.vpc_id
  service_name      = "com.amazonaws.${var.region}.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = var.route_table_ids
}

resource "aws_cloudwatch_log_group" "worker" {
  name              = "/tessera/${var.name}"
  retention_in_days = var.log_retention_days
}

resource "aws_ecs_cluster" "workers" {
  name = var.name
}

resource "aws_ecs_task_definition" "worker" {
  family                   = var.name
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = var.cpu
  memory                   = var.memory
  task_role_arn            = aws_iam_role.task.arn
  execution_role_arn       = aws_iam_role.execution.arn

  ephemeral_storage {
    size_in_gib = 100
  }

  container_definitions = jsonencode([
    {
      name         = "certs"
      image        = var.image
      essential    = false
      entryPoint   = ["/bin/sh", "-c"]
      command      = ["printf '%s' \"$CA\" > /run/tessera/ca.pem && printf '%s' \"$CERT\" > /run/tessera/worker.pem && printf '%s' \"$KEY\" > /run/tessera/worker.key"]
      environment  = [{ name = "CA", value = var.pool_ca_pem }, { name = "CERT", value = var.pool_cert_pem }]
      secrets      = [{ name = "KEY", valueFrom = aws_secretsmanager_secret.pool_key.arn }]
      mountPoints  = [{ sourceVolume = "certs", containerPath = "/run/tessera" }]
    },
    {
      name           = "worker"
      image          = var.image
      essential      = true
      command        = ["tessera-worker", "--vpc"]
      environment    = local.environment
      dependsOn      = [{ containerName = "certs", condition = "SUCCESS" }]
      mountPoints    = [{ sourceVolume = "certs", containerPath = "/run/tessera", readOnly = true }, { sourceVolume = "scratch", containerPath = "/scratch" }]
      readonlyRootFilesystem = true
      user           = "10001"
      logConfiguration = {
        logDriver = "awslogs"
        options = {
          "awslogs-group"         = aws_cloudwatch_log_group.worker.name
          "awslogs-region"        = var.region
          "awslogs-stream-prefix" = "worker"
        }
      }
    },
  ])

  volume {
    name = "certs"
  }

  volume {
    name = "scratch"
  }
}

resource "aws_ecs_service" "worker" {
  name            = var.name
  cluster         = aws_ecs_cluster.workers.id
  task_definition = aws_ecs_task_definition.worker.arn
  desired_count   = var.worker_count
  launch_type     = "FARGATE"

  network_configuration {
    subnets          = var.subnet_ids
    security_groups  = [aws_security_group.worker.id]
    assign_public_ip = false
  }

  deployment_minimum_healthy_percent = 50
  deployment_maximum_percent         = 200
}
