# EKS Cluster IAM Role ARN
output "eks_cluster_role_arn" {
  description = "IAM role ARN for EKS cluster"
  value       = aws_iam_role.eks_cluster.arn
}

# EKS Worker Node IAM Role ARN
output "eks_node_role_arn" {
  description = "IAM role ARN for EKS worker nodes"
  value       = aws_iam_role.eks_node.arn
}

# EKS Cluster IAM Role Name
output "eks_cluster_role_name" {
  description = "IAM role name for EKS cluster"
  value       = aws_iam_role.eks_cluster.name
}

# EKS Worker Node IAM Role Name
output "eks_node_role_name" {
  description = "IAM role name for EKS worker nodes"
  value       = aws_iam_role.eks_node.name
}