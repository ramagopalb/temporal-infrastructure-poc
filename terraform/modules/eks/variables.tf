variable "project" {
  description = "Project name, used as a prefix for all resource names."
  type        = string

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{2,29}$", var.project))
    error_message = "Project name must be 3-30 lowercase alphanumeric characters or hyphens."
  }
}

variable "environment" {
  description = "Deployment environment (prod, staging, dev)."
  type        = string

  validation {
    condition     = contains(["prod", "staging", "dev"], var.environment)
    error_message = "Environment must be one of: prod, staging, dev."
  }
}

variable "vpc_id" {
  description = "VPC ID where the EKS cluster will be deployed."
  type        = string
}

variable "private_subnet_ids" {
  description = "List of private subnet IDs for EKS node groups (one per AZ recommended)."
  type        = list(string)

  validation {
    condition     = length(var.private_subnet_ids) >= 2
    error_message = "At least 2 private subnets are required for high availability."
  }
}

variable "kubernetes_version" {
  description = "Kubernetes version for the EKS cluster."
  type        = string
  default     = "1.29"
}

variable "enable_public_endpoint" {
  description = "Whether to enable the public EKS API endpoint. Disable in production."
  type        = bool
  default     = false
}

variable "public_access_cidrs" {
  description = "CIDR blocks allowed to access the public EKS endpoint. Only used if enable_public_endpoint=true."
  type        = list(string)
  default     = []
}

variable "temporal_instance_types" {
  description = "EC2 instance types for the Temporal system node group."
  type        = list(string)
  default     = ["c6i.xlarge", "c6a.xlarge"]
}

variable "temporal_desired_nodes" {
  description = "Desired number of nodes in the temporal-system node group."
  type        = number
  default     = 3
}

variable "cassandra_instance_types" {
  description = "EC2 instance types for the CassandraDB node group. Storage-optimised recommended."
  type        = list(string)
  default     = ["r6i.2xlarge", "r6a.2xlarge"]
}

variable "cassandra_min_nodes" {
  description = "Minimum number of CassandraDB nodes."
  type        = number
  default     = 3
}

variable "cassandra_max_nodes" {
  description = "Maximum number of CassandraDB nodes."
  type        = number
  default     = 12
}

variable "cassandra_desired_nodes" {
  description = "Desired number of CassandraDB nodes."
  type        = number
  default     = 9

  validation {
    condition     = var.cassandra_desired_nodes >= 3
    error_message = "CassandraDB requires at least 3 nodes for a valid ring."
  }
}

variable "worker_instance_types" {
  description = "EC2 instance types for Temporal worker node group (Spot)."
  type        = list(string)
  default     = ["m6i.large", "m6a.large", "m5.large", "m5a.large"]
}

variable "worker_desired_nodes" {
  description = "Initial desired number of worker nodes."
  type        = number
  default     = 3
}

variable "worker_max_nodes" {
  description = "Maximum number of worker nodes (autoscaled by operator)."
  type        = number
  default     = 50
}

variable "cold_tier_s3_bucket" {
  description = "S3 bucket name for CassandraDB cold tier storage. Empty disables cold tier."
  type        = string
  default     = ""
}

variable "tags" {
  description = "Additional tags to apply to all resources."
  type        = map(string)
  default     = {}
}
