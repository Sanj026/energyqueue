mock_provider "aws" {}
variables {
  client_ip  = "192.0.2.1"
  public_key = "mock"
}
run "disposable" {
  command = plan
  assert {
    condition     = aws_instance.lab.instance_type == "t4g.small" && aws_instance.lab.instance_initiated_shutdown_behavior == "terminate" && one(aws_instance.lab.root_block_device).delete_on_termination && strcontains(aws_instance.lab.user_data, "shutdown -h +20")
    error_message = "Check cost and shutdown settings."
  }
  assert {
    condition     = one(aws_security_group.lab.ingress).from_port == 22 && one(aws_security_group.lab.ingress).to_port == 22 && one(one(aws_security_group.lab.ingress).cidr_blocks) == "192.0.2.1/32"
    error_message = "Only the client IP should be able to reach SSH."
  }
}
