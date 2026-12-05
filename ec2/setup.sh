#!/usr/bin/env bash
# One-time setup on a fresh Amazon Linux 2023 EC2 instance.
#   bash ec2/setup.sh            # process worker
#   bash ec2/setup.sh --docker   # also install Docker and build the image
set -euo pipefail

sudo dnf install -y git python3.11 python3.11-pip

python3.11 -m venv ~/venv
~/venv/bin/pip install --upgrade pip
~/venv/bin/pip install -r requirements.txt

if [[ "${1:-}" == "--docker" ]]; then
  sudo dnf install -y docker
  sudo systemctl enable --now docker
  sudo usermod -aG docker ec2-user
  ~/venv/bin/pip install prefect-docker
  sudo docker build -t bank-pipeline:latest .
  echo "Docker installed. Log out and back in once so ec2-user can use docker."
fi

echo "Done. Next: source ~/venv/bin/activate && prefect cloud login"
