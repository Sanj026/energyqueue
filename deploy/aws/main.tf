terraform {
  required_version = ">= 1.9"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
}
provider "aws" {
  region = "us-east-1"
}
variable "client_ip" {
  type = string
  validation {
    condition     = can(cidrnetmask("${var.client_ip}/32"))
    error_message = "Provide a single IPv4 address."
  }
}
variable "public_key" { type = string }

data "aws_vpc" "default" { default = true }
data "aws_ami" "linux" {
  filter {
    name   = "free-tier-eligible"
    values = ["true"]
  }
  most_recent = true
  owners      = ["amazon"]
  filter {
    name   = "name"
    values = ["al2023-ami-2023.*-kernel-6.1-arm64"]
  }
}
resource "aws_key_pair" "lab" {
  key_name_prefix = "eq-bench-"
  public_key      = var.public_key
  tags            = { Project = "EnergyQueue", Name = "energyqueue-disposable-benchmark" }
}
resource "aws_security_group" "lab" {
  name_prefix = "eq-bench-"
  vpc_id      = data.aws_vpc.default.id
  ingress {
    from_port   = 22
    to_port     = 22
    protocol    = "tcp"
    cidr_blocks = ["${var.client_ip}/32"]
  }
  egress {
    from_port   = 443
    to_port     = 443
    protocol    = "tcp"
    cidr_blocks = ["0.0.0.0/0"]
  }
  tags = { Project = "EnergyQueue", Name = "energyqueue-disposable-benchmark" }
}
resource "aws_instance" "lab" {
  ami                                  = data.aws_ami.linux.id
  instance_type                        = "t4g.small"
  associate_public_ip_address          = true
  key_name                             = aws_key_pair.lab.key_name
  vpc_security_group_ids               = [aws_security_group.lab.id]
  instance_initiated_shutdown_behavior = "terminate"
  credit_specification { cpu_credits = "standard" }
  metadata_options { http_tokens = "required" }
  root_block_device {
    volume_type           = "gp3"
    volume_size           = 8
    encrypted             = true
    delete_on_termination = true
  }
  user_data = <<-SCRIPT
    #!/bin/bash
    set -eu
    shutdown -h +20
    ssh-keygen -lf /etc/ssh/ssh_host_ed25519_key.pub >/dev/console
    dnf install -y docker
    systemctl enable --now docker
  SCRIPT
  tags      = { Project = "EnergyQueue", Name = "energyqueue-disposable-benchmark" }
}
output "ip" { value = aws_instance.lab.public_ip }
output "id" { value = aws_instance.lab.id }
