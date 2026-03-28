output "cluster_name" {
  description = "EKS cluster name."
  value       = aws_eks_cluster.main.name
}

output "cluster_endpoint" {
  description = "EKS cluster API server endpoint."
  value       = aws_eks_cluster.main.endpoint
}

output "cluster_certificate_authority" {
  description = "Base64-encoded certificate authority data for the cluster."
  value       = aws_eks_cluster.main.certificate_authority[0].data
  sensitive   = true
}

output "cluster_oidc_issuer_url" {
  description = "OIDC issuer URL for IRSA configuration."
  value       = aws_eks_cluster.main.identity[0].oidc[0].issuer
}

output "oidc_provider_arn" {
  description = "ARN of the IAM OIDC provider for IRSA."
  value       = aws_iam_openid_connect_provider.eks.arn
}

output "node_role_arn" {
  description = "IAM role ARN for EKS worker nodes."
  value       = aws_iam_role.eks_node.arn
}

output "temporal_operator_role_arn" {
  description = "IAM role ARN for the Temporal operator (IRSA — S3 cold tier access)."
  value       = aws_iam_role.temporal_operator.arn
}

output "kms_key_arn" {
  description = "KMS key ARN used for EKS secrets encryption."
  value       = aws_kms_key.eks.arn
}

output "cluster_security_group_id" {
  description = "Security group ID for the EKS cluster control plane."
  value       = aws_security_group.eks_cluster.id
}
