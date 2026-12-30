terraform {
  required_version = ">= 1.7.0"
  backend "s3" {
    bucket         = "enterprise-tfstate-devsecops-14"
    key            = "staging/data-platform/terraform.tfstate"
    region         = "us-east-1"
    dynamodb_table = "enterprise-tflock-devsecops-14"
    encrypt        = true
  }
}
