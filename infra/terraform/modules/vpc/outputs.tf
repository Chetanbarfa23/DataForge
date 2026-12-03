# VPC ID
output "vpc_id" {
  description = "ID of the DataForge VPC"
  value       = aws_vpc.dataforge.id
}

# VPC CIDR
output "vpc_cidr" {
  description = "CIDR block of the DataForge VPC"
  value       = aws_vpc.dataforge.cidr_block
}

# Public subnet IDs
output "public_subnet_ids" {
  description = "IDs of public subnets"
  value       = aws_subnet.public[*].id
}

# Private subnet IDs
output "private_subnet_ids" {
  description = "IDs of private subnets"
  value       = aws_subnet.private[*].id
}

# Availability Zones
output "availability_zones" {
  description = "Availability zones used by DataForge"
  value       = var.availability_zones
}

# Internet Gateway ID
output "internet_gateway_id" {
  description = "ID of the DataForge Internet Gateway"
  value       = aws_internet_gateway.dataforge.id
}

