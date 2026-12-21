#!/bin/sh
# shellcheck shell=busybox
set -euo pipefail

# The Compose network provides this dedicated server. Never inherit a host NATS context.
export NATS_URL=nats://nats:4222
if nats kv info POLICY_DATA >/dev/null 2>&1; then
  echo 'Using the existing example bucket without modifying it.'
  exit 0
fi

nats kv add POLICY_DATA --replicas=1 --history=10

admins=550e8400-e29b-41d4-a716-446655440000
nats kv create POLICY_DATA "$admins.metadata" '{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "name": "Administrators",
  "description": "System administrators group",
  "created_at": "2024-01-15T10:00:00Z"
}'
nats kv create POLICY_DATA "$admins.members.123e4567-e89b-12d3-a456-426614174000" '{
  "user_id": "123e4567-e89b-12d3-a456-426614174000",
  "joined_at": "2024-01-15T10:05:00Z",
  "role": "admin"
}'
nats kv create POLICY_DATA "$admins.members.234e5678-e89b-12d3-a456-426614174001" '{
  "user_id": "234e5678-e89b-12d3-a456-426614174001",
  "joined_at": "2024-01-15T10:10:00Z",
  "role": "member"
}'
nats kv create POLICY_DATA "$admins.permissions.perm-admin-api" '{
  "id": "perm-admin-api",
  "resource": "api",
  "action": "admin",
  "effect": "allow"
}'
nats kv create POLICY_DATA "$admins.permissions.perm-admin-users" '{
  "id": "perm-admin-users",
  "resource": "users",
  "action": "manage",
  "effect": "allow"
}'
devs=660e8400-e29b-41d4-a716-446655440001
nats kv create POLICY_DATA "$devs.metadata" '{
  "id": "660e8400-e29b-41d4-a716-446655440001",
  "name": "Developers",
  "description": "Development team group",
  "created_at": "2024-01-15T10:30:00Z"
}'
nats kv create POLICY_DATA "$devs.members.345e6789-e89b-12d3-a456-426614174002" '{
  "user_id": "345e6789-e89b-12d3-a456-426614174002",
  "joined_at": "2024-01-15T10:35:00Z",
  "role": "lead"
}'
nats kv create POLICY_DATA "$devs.members.234e5678-e89b-12d3-a456-426614174001" '{
  "user_id": "234e5678-e89b-12d3-a456-426614174001",
  "joined_at": "2024-01-15T10:40:00Z",
  "role": "member"
}'
nats kv create POLICY_DATA "$devs.permissions.perm-dev-code" '{
  "id": "perm-dev-code",
  "resource": "code",
  "action": "write",
  "effect": "allow"
}'
nats kv create POLICY_DATA "$devs.permissions.perm-dev-deploy" '{
  "id": "perm-dev-deploy",
  "resource": "deployment",
  "action": "deploy",
  "effect": "allow"
}'
readers=770e8400-e29b-41d4-a716-446655440002
nats kv create POLICY_DATA "$readers.metadata" '{
  "id": "770e8400-e29b-41d4-a716-446655440002",
  "name": "ReadOnly Users",
  "description": "Read-only access group",
  "created_at": "2024-01-15T11:00:00Z"
}'
nats kv create POLICY_DATA "$readers.members.456e7890-e89b-12d3-a456-426614174003" '{
  "user_id": "456e7890-e89b-12d3-a456-426614174003",
  "joined_at": "2024-01-15T11:05:00Z",
  "role": "member"
}'
nats kv create POLICY_DATA "$readers.permissions.perm-readonly-data" '{
  "id": "perm-readonly-data",
  "resource": "data",
  "action": "read",
  "effect": "allow"
}'
nats kv create POLICY_DATA permit-groups-default.metadata '{
  "id": "permit-groups-default",
  "name": "Default Group",
  "description": "Default group for non-grouped data",
  "created_at": "2024-01-15T10:00:00Z"
}'
nats kv create POLICY_DATA permit-groups-default.users '[
  "550e8400-e29b-41d4-a716-446655440000",
  "660e8400-e29b-41d4-a716-446655440001"
]'
