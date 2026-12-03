module "s3" {
  source = "../../modules/s3"

  bucket_name = var.bucket_name
}

module "iam" {
  source = "../../modules/iam"

  role_name  = "dataforge-github-actions"
  bucket_arn = "arn:aws:s3:::dataforge-bronze-chetan-2026"
}
module "ecr" {
  source = "../../modules/ecr"
}

# DataForge VPC Infrastructure
module "vpc" {
  source = "../../modules/vpc"

  project_name = var.project_name
}

# DataForge EKS Infrastructure
module "eks" {
  source = "../../modules/eks"

  project_name = var.project_name

  # EKS control plane networking
  cluster_subnet_ids = module.vpc.private_subnet_ids

  # Worker nodes networking
  node_subnet_ids = module.vpc.public_subnet_ids

  # Restrict Kubernetes API access
  cluster_admin_cidrs = ["103.27.51.111/32"]

  # Development worker configuration
  instance_types = ["t3.medium"]

  desired_size = 1
  min_size     = 1
  max_size     = 1

  depends_on = [module.vpc]
}