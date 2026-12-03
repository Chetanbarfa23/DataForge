resource "aws_ecr_repository" "dataforge" {
  name                 = "dataforge-airflow"
  image_tag_mutability = "IMMUTABLE"

  image_scanning_configuration {
    scan_on_push = true
  }

  encryption_configuration {
    encryption_type = "AES256"
  }

  tags = {
    Project     = "DataForge"
    Environment = "dev"
    ManagedBy   = "Terraform"
  }
}


resource "aws_ecr_lifecycle_policy" "dataforge" {
  repository = aws_ecr_repository.dataforge.name

  policy = jsonencode({
    rules = [
      {
        rulePriority = 1
        description  = "Retain the latest 10 images"
        selection = {
          tagStatus   = "any"
          countType   = "imageCountMoreThan"
          countNumber = 10
        }
        action = {
          type = "expire"
        }
      }
    ]
  })
}


