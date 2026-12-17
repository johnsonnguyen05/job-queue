variable "name" {
  description = "Prefix for every resource name"
  type        = string
  default     = "job-queue"
}

variable "region" {
  type    = string
  default = "us-east-1"
}

variable "vpc_cidr" {
  type    = string
  default = "10.40.0.0/16"
}

variable "image_tag" {
  description = "Tag of the job-queue image in ECR (push it before applying the services)"
  type        = string
  default     = "latest"
}

variable "api_count" {
  type    = number
  default = 2
}

variable "worker_min" {
  type    = number
  default = 2
}

variable "worker_max" {
  type    = number
  default = 8
}

variable "worker_concurrency" {
  type    = number
  default = 32
}

variable "db_instance_class" {
  type    = string
  default = "db.m7g.large"
}

variable "db_engine_version" {
  type    = string
  default = "17"
}

variable "db_multi_az" {
  description = "Standby replica in a second AZ (recommended in production; doubles the RDS cost)"
  type        = bool
  default     = false
}
