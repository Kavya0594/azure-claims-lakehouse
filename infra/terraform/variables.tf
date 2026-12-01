variable "location" {
  type    = string
  default = "East US"
}

variable "project_name" {
  type    = string
  default = "claimsdl"
}

variable "environment" {
  type    = string
  default = "dev"
}

variable "tags" {
  type    = map(string)
  default = {
    workload   = "claims-lakehouse"
    managed_by = "terraform"
  }
}
