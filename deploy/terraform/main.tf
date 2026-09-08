variable "env" { default = "prod" }
resource "kubernetes_namespace" "sentinel" { metadata { name = "sentinel-${var.env}" } }
