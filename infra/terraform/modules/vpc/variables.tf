# Project name
variable "project_name" {
  description = "Name of the DataForge project"
  type        = string
  default     = "dataforge"
}

# VPC CIDR
variable "vpc_cidr" {
  description = "CIDR block for DataForge VPC"
  type        = string
  default     = "10.0.0.0/16"
}

# AWS Availability Zones
variable "availability_zones" {
  description = "Availability zones for DataForge VPC"
  type        = list(string)
  default = [
    "ap-southeast-2a",
    "ap-southeast-2b"
  ]
}

# Public subnet CIDRs
variable "public_subnet_cidrs" {
  description = "CIDR blocks for public subnets"
  type        = list(string)
  default = [
    "10.0.1.0/24",
    "10.0.2.0/24"
  ]
}

# Private subnet CIDRs
variable "private_subnet_cidrs" {
  description = "CIDR blocks for private subnets"
  type        = list(string)
  default = [
    "10.0.11.0/24",
    "10.0.12.0/24"
  ]
}