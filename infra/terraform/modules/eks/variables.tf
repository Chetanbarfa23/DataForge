variable "project_name" {
  description = "Name of the DataForge project"
  type        = string
  default     = "dataforge"
}

variable "cluster_admin_cidrs" {
  description = "Public IP addresses allowed to access the EKS API"
  type        = list(string)
}

variable "cluster_subnet_ids" {
  description = "Private subnet IDs for the EKS control plane"
  type        = list(string)
}

variable "node_subnet_ids" {
  description = "Public subnet IDs for EKS worker nodes"
  type        = list(string)
}

variable "instance_types" {
  description = "EC2 instance types for EKS worker nodes"
  type        = list(string)
  default     = ["t3.medium"]
}

variable "desired_size" {
  description = "Desired number of EKS worker nodes"
  type        = number
  default     = 1
}

variable "min_size" {
  description = "Minimum number of EKS worker nodes"
  type        = number
  default     = 1
}

variable "max_size" {
  description = "Maximum number of EKS worker nodes"
  type        = number
  default     = 1
}