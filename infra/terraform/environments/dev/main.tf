# ==========================================
# DataForge S3 Module
# ==========================================
module "s3" {
  source      = "../../modules/s3"
  bucket_name = var.bucket_name
}
# ==========================================
# DataForge IAM Module
# ==========================================
module "iam" {
  source     = "../../modules/iam"
  role_name  = "dataforge-github-actions"
  bucket_arn = "arn:aws:s3:::dataforge-bronze-chetan-2026"
}
# ==========================================
# DataForge ECR Module
# ==========================================
module "ecr" {
  source = "../../modules/ecr"
}
# ==========================================
# DataForge VPC Module
# ==========================================
module "vpc" {
  source       = "../../modules/vpc"
  project_name = var.project_name
}