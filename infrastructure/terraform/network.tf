# Minimal network for the Glue connection "Test connection".
#
# OFF by default (enable_glue_vpc = false): nothing here exists and nothing is billed.
# Turn it ON only to demonstrate the test, then turn it OFF again in the next PR.
#
# Cost while ON (us-east-2 list prices): NAT Gateway ~0.045 USD/h + public IPv4 ~0.005 USD/h
# (~1.2 USD per day if forgotten). VPC, subnets, route tables, security group and the S3
# gateway endpoint are free.
#
#   Glue test ENI (private subnet) --> NAT Gateway (public subnet) --> Internet --> Neon (TLS)
#                                  \-> S3 gateway endpoint (free, no NAT traffic for S3)

locals {
  glue_vpc_count = var.enable_glue_vpc ? 1 : 0
}

data "aws_availability_zones" "available" {
  state = "available"
}

resource "aws_vpc" "glue" {
  count                = local.glue_vpc_count
  cidr_block           = "10.20.0.0/16"
  enable_dns_support   = true
  enable_dns_hostnames = true

  tags = merge(local.tags, { Name = "lakehouse-glue-${var.environment}" })
}

resource "aws_internet_gateway" "glue" {
  count  = local.glue_vpc_count
  vpc_id = aws_vpc.glue[0].id

  tags = merge(local.tags, { Name = "lakehouse-glue-${var.environment}" })
}

resource "aws_subnet" "glue_public" {
  count             = local.glue_vpc_count
  vpc_id            = aws_vpc.glue[0].id
  cidr_block        = "10.20.0.0/24"
  availability_zone = data.aws_availability_zones.available.names[0]

  tags = merge(local.tags, { Name = "lakehouse-glue-public-${var.environment}" })
}

resource "aws_subnet" "glue_private" {
  count             = local.glue_vpc_count
  vpc_id            = aws_vpc.glue[0].id
  cidr_block        = "10.20.1.0/24"
  availability_zone = data.aws_availability_zones.available.names[0]

  tags = merge(local.tags, { Name = "lakehouse-glue-private-${var.environment}" })
}

resource "aws_eip" "glue_nat" {
  count  = local.glue_vpc_count
  domain = "vpc"

  tags = merge(local.tags, { Name = "lakehouse-glue-nat-${var.environment}" })
}

resource "aws_nat_gateway" "glue" {
  count         = local.glue_vpc_count
  allocation_id = aws_eip.glue_nat[0].id
  subnet_id     = aws_subnet.glue_public[0].id

  tags       = merge(local.tags, { Name = "lakehouse-glue-${var.environment}" })
  depends_on = [aws_internet_gateway.glue]
}

resource "aws_route_table" "glue_public" {
  count  = local.glue_vpc_count
  vpc_id = aws_vpc.glue[0].id

  route {
    cidr_block = "0.0.0.0/0"
    gateway_id = aws_internet_gateway.glue[0].id
  }

  tags = merge(local.tags, { Name = "lakehouse-glue-public-${var.environment}" })
}

resource "aws_route_table_association" "glue_public" {
  count          = local.glue_vpc_count
  subnet_id      = aws_subnet.glue_public[0].id
  route_table_id = aws_route_table.glue_public[0].id
}

resource "aws_route_table" "glue_private" {
  count  = local.glue_vpc_count
  vpc_id = aws_vpc.glue[0].id

  route {
    cidr_block     = "0.0.0.0/0"
    nat_gateway_id = aws_nat_gateway.glue[0].id
  }

  tags = merge(local.tags, { Name = "lakehouse-glue-private-${var.environment}" })
}

resource "aws_route_table_association" "glue_private" {
  count          = local.glue_vpc_count
  subnet_id      = aws_subnet.glue_private[0].id
  route_table_id = aws_route_table.glue_private[0].id
}

# Free: S3 traffic from the private subnet does not go through the NAT
resource "aws_vpc_endpoint" "glue_s3" {
  count             = local.glue_vpc_count
  vpc_id            = aws_vpc.glue[0].id
  service_name      = "com.amazonaws.${var.region}.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = [aws_route_table.glue_private[0].id]

  tags = merge(local.tags, { Name = "lakehouse-glue-s3-${var.environment}" })
}

# Glue requires a self-referencing rule (all TCP from the same group) on the connection's group
resource "aws_security_group" "glue" {
  count       = local.glue_vpc_count
  name        = "lakehouse-glue-${var.environment}"
  description = "Glue connection ENIs: self-referencing TCP, all egress"
  vpc_id      = aws_vpc.glue[0].id

  ingress {
    description = "Glue self-referencing rule"
    from_port   = 0
    to_port     = 65535
    protocol    = "tcp"
    self        = true
  }

  egress {
    description = "Neon over TLS and AWS APIs"
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }

  tags = merge(local.tags, { Name = "lakehouse-glue-${var.environment}" })
}
