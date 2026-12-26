# Azure: one VM

Terraform for running the whole stack (services, Kafka, databases, observability) on one Ubuntu VM in Azure.
Only SSH is open, and only from your IP; the app and Grafana are reached through an SSH tunnel.

| Creates | |
| --- | --- |
| Resource group `rg-ticketing-dev` | Everything else lives in it |
| Virtual network, subnet, network security group | SSH from `admin_ip` only; all other inbound traffic denied |
| Public IP, network interface | Static while it exists |
| VM `Standard_B4as_v2` (4 vCPU, 16 GB), Ubuntu 24.04, 64 GB SSD | Docker and PowerShell installed on first boot (`cloud-init.yaml`) |

Costs about $0.20 per hour until you run `terraform destroy`.

Defaults to `eastasia`. If your subscription doesn't allow that region or VM size, set `location` and
`vm_size` in `terraform.tfvars`.

## Deploy

Needs the Azure CLI, Terraform and an SSH key. Run from the repository root.

```powershell
az login
cp infra/azure/terraform.tfvars.example infra/azure/terraform.tfvars   # then fill it in
terraform -chdir=infra/azure init
terraform -chdir=infra/azure plan     # read what will be created
terraform -chdir=infra/azure apply
```

Copy the code and your `.env` to the VM, then log in:

```powershell
$ip = terraform -chdir=infra/azure output -raw public_ip
git archive --format=tar.gz -o app.tar.gz main
scp app.tar.gz .env "azureuser@${ip}:~/"
ssh "azureuser@$ip" 'cloud-init status --wait'   # first boot installs Docker; wait for it
ssh "azureuser@$ip"
```

On the VM, start the stack and run the demo:

```bash
mkdir -p app && tar -xzf app.tar.gz -C app && mv .env app/ && cd app
for s in postgres kafka redis gateway; do docker compose --profile app build $s; done
OTEL_EXPORT_ENABLED=true docker compose -f compose.yml -f compose.ghcr.yml --profile app --profile observability up --detach --wait
pwsh ./scripts/demo.ps1
```

The shared images are built one at a time because building them together failed on this VM.

Open the tunnel in a second terminal, then use <http://localhost:8080> and Grafana at <http://localhost:3000>:

```powershell
$ip = terraform -chdir=infra/azure output -raw public_ip
ssh -N -L 8080:localhost:8080 -L 3000:localhost:3000 "azureuser@$ip"
```

## Remove everything

```powershell
terraform -chdir=infra/azure destroy
az group list --output table   # rg-ticketing-dev is gone
```

`NetworkWatcherRG` may remain: Azure creates it by itself, and it is free.

## Verified run

26 December 2026: all 19 containers up, demo passed, then destroyed.

**Created by Terraform**

![Resources in the Azure portal](../../docs/images/azure/01-portal-resource-group.png)

**Running on the VM**

![All 19 containers up on the VM](../../docs/images/azure/02-containers-running.png)

**Direct access blocked, tunnel works**

![Direct request times out; tunnelled request returns the demo concert](../../docs/images/azure/05-firewall-direct-vs-tunnel.png)

**Grafana under light load**

![Grafana overview dashboard](../../docs/images/azure/04-grafana-dashboard.png)
