# Azure: one VM

Terraform for running the whole stack (services, Kafka, databases, observability) on one Ubuntu VM in Azure.
Only SSH is open, and only from your IP; the app and Grafana are reached through an SSH tunnel.

| Creates | |
| --- | --- |
| Resource group `rg-ticketing-dev` | Everything else lives in it |
| Virtual network, subnet, network security group | SSH from `admin_ip` only; all other inbound traffic denied |
| Public IP, network interface | Static while it exists |
| VM `Standard_B4as_v2` (4 vCPU, 16 GB), Ubuntu 24.04, 64 GB SSD | Docker and PowerShell installed on first boot (`cloud-init.yaml`) |

Roughly $0.20 per hour while it exists; nothing after `terraform destroy`. State stays local and git-ignored.

Defaults to `eastasia`. To use another region or size, set `location` and `vm_size` in `terraform.tfvars`;
some subscriptions restrict regions or sizes (`az vm list-skus --location <region> --size Standard_B -o table`).

## Deploy

```powershell
az login
cp infra/azure/terraform.tfvars.example infra/azure/terraform.tfvars   # then fill it in
terraform -chdir=infra/azure init
terraform -chdir=infra/azure plan     # read what will be created
terraform -chdir=infra/azure apply
```

Copy the code and your `.env`, then start the stack on the VM:

```powershell
$ip = terraform -chdir=infra/azure output -raw public_ip
git archive --format=tar.gz -o app.tar.gz main
scp app.tar.gz .env "azureuser@${ip}:~/"
ssh "azureuser@$ip" 'cloud-init status --wait'   # first boot installs Docker; wait for it
# A new login, so it has the docker group added during first boot:
ssh "azureuser@$ip" 'mkdir -p app && tar -xzf app.tar.gz -C app && mv .env app/ && cd app && OTEL_EXPORT_ENABLED=true docker compose --profile app --profile observability up --build --detach --wait'
```

Smoke-test on the VM: `ssh "azureuser@$ip"`, then `cd app && pwsh`, load `.env` into the session and
run the [Quick start](../../README.md#quick-start) cutover and smoke scripts:

```powershell
Get-Content .env | Where-Object { $_ -match '^([A-Z_][A-Z0-9_]*)=(.*)$' } | ForEach-Object { Set-Item "env:$($Matches[1])" $Matches[2] }
$env:COMPOSE_PROFILES = 'app,observability'
```

Open the tunnel in a second terminal, then use <http://localhost:8080> and Grafana at <http://localhost:3000>:

```powershell
ssh -N -L 8080:localhost:8080 -L 3000:localhost:3000 "azureuser@$ip"
```

## Remove everything

```powershell
terraform -chdir=infra/azure destroy
az group list --output table   # rg-ticketing-dev is gone
```

Azure also creates `NetworkWatcherRG` with the first virtual network in a region. It is free and outside
Terraform's state; remove it with `az group delete -n NetworkWatcherRG --yes` if you like.

## Verified run

| | |
| --- | --- |
| Resources Terraform created | ![Resource group in the Azure portal](../../docs/images/azure/01-portal-resource-group.png) |
| Stack running on the VM | ![All containers up on the VM](../../docs/images/azure/02-containers-running.png) |
| One checkout, traced | ![Checkout trace overview](../../docs/images/azure/03-trace-overview.png) |
| Business IDs on the span | ![Checkout and hold IDs on the request span](../../docs/images/azure/03b-span-attributes.png) |
| Booking calls Inventory, one trace | ![Inventory spans nested under Booking's HTTP call](../../docs/images/azure/03c-booking-calls-inventory.png) |
| Dashboard under light load | ![Grafana overview dashboard](../../docs/images/azure/04-grafana-dashboard.png) |
| Direct access blocked, tunnel works | ![Direct request times out; tunnelled request returns 200](../../docs/images/azure/05-firewall-direct-vs-tunnel.png) |
| Torn down | ![terraform destroy and the remaining resource groups](../../docs/images/azure/06-destroyed.png) |
