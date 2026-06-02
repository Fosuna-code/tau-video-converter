# CI/CD Deploy Setup (GitHub Actions → EC2)

One-time setup to enable auto-deploy on every push to the `prod` branch.

The workflow (`/.github/workflows/deploy.yml`) SSHes into the EC2 with a CI-only key, which is locked to a single forced command (`/home/ubuntu/ci-deploy.sh`). The CI key cannot get a shell — it can only run `deploy <sha>` or `smoke`.

Files involved (already in the repo):
- `.github/workflows/deploy.yml` — the workflow.
- `ci-deploy.sh` — the forced-command script (copy to EC2 in step 3).
- This doc.

---

## Step 1 — Generate a CI-only SSH keypair

On your laptop, **not your normal admin key**:

```bash
ssh-keygen -t ed25519 -f ~/.ssh/tau-ci-deploy -C "ci@github" -N ""
```

You now have:
- `~/.ssh/tau-ci-deploy` — private key (goes into GitHub secrets).
- `~/.ssh/tau-ci-deploy.pub` — public key (goes onto the EC2).

Never use this key from your laptop after setup. It exists only so GitHub Actions can SSH in.

---

## Step 2 — Add GitHub Actions secrets

In the repo on GitHub: **Settings → Secrets and variables → Actions → New repository secret**. Add three:

| Name | Value |
|---|---|
| `EC2_HOST` | EC2 public DNS or IP (e.g. `32.196.218.180`) |
| `EC2_USER` | `ubuntu` |
| `EC2_SSH_KEY` | Full contents of `~/.ssh/tau-ci-deploy` (the **private** key, including `-----BEGIN/END-----` lines) |

---

## Step 3 — Install `ci-deploy.sh` on the EC2

SSH in as `ubuntu` (with your normal key), then:

```bash
# Pull the script from the repo
cd ~/tau-video-converter && git pull

# Copy to its install location
sudo install -o ubuntu -g ubuntu -m 750 ci-deploy.sh /home/ubuntu/ci-deploy.sh

# Verify
ls -l /home/ubuntu/ci-deploy.sh
```

If `~/tau-video-converter` is not at `/home/ubuntu/tau-video-converter`, set `REPO_DIR=...` inside the script or via an env file. Default expects that path.

---

## Step 4 — Authorize the CI key with a forced command

Append the CI **public** key to `~ubuntu/.ssh/authorized_keys` with the forced-command prefix. Replace `AAAA...ci@github` with the actual public key contents from your laptop's `~/.ssh/tau-ci-deploy.pub`:

```bash
sudo -u ubuntu bash -c 'cat >> /home/ubuntu/.ssh/authorized_keys' <<'EOF'
command="/home/ubuntu/ci-deploy.sh",no-port-forwarding,no-agent-forwarding,no-pty,no-X11-forwarding,no-user-rc ssh-ed25519 AAAA...REPLACE_ME... ci@github
EOF
sudo chmod 600 /home/ubuntu/.ssh/authorized_keys
sudo chown ubuntu:ubuntu /home/ubuntu/.ssh/authorized_keys
```

Effect: a session opened with this key cannot run anything except `/home/ubuntu/ci-deploy.sh`, which itself only handles `deploy <sha>` and `smoke`.

---

## Step 5 — Restrict sudo for the deploy commands

The script needs three sudo actions: install the binary, restart the service, and run `--check` as `video-worker`. Grant just these, no password:

```bash
sudo visudo -f /etc/sudoers.d/ci-deploy
```

Paste:

```
ubuntu ALL=(root) NOPASSWD: /usr/bin/install -o root -g root -m 755 /home/ubuntu/tau-video-converter/target/release/video-worker /usr/local/bin/video-worker
ubuntu ALL=(root) NOPASSWD: /bin/systemctl restart video-worker
ubuntu ALL=(root) NOPASSWD: /bin/systemctl is-active video-worker
ubuntu ALL=(video-worker) NOPASSWD: /usr/local/bin/video-worker --check
```

Save and exit. `visudo` will validate syntax before writing. If it complains, fix and retry — do **not** edit `/etc/sudoers` directly.

Verify (should succeed without prompting):

```bash
sudo /bin/systemctl is-active video-worker
sudo -u video-worker /usr/local/bin/video-worker --check
```

---

## Step 6 — Create the `prod` branch

If it doesn't exist yet (replace `milstone_0` with whatever should ship first):

```bash
# In a local clone of the repo
git checkout milstone_0
git pull
git checkout -b prod
git push -u origin prod
```

On GitHub: **Settings → Branches → Add branch protection rule** for `prod`:
- Require pull request before merging.
- Require status checks (once you have CI tests).
- Restrict who can push.

---

## Step 7 — Test it

Make a trivial commit on `prod` (e.g. tweak a comment) and push.

```bash
git push origin prod
```

Watch **Actions** tab in GitHub. The workflow should:
1. `Configure SSH` (writes the deploy key, populates known_hosts).
2. `Trigger forced-command deploy` (runs `ssh ubuntu@host "deploy <sha>"`).
3. `Smoke test` (runs `ssh ubuntu@host "smoke"`).

If the smoke step fails, the binary on the EC2 will already be the new one but `--check` failed — investigate logs:

```bash
sudo journalctl -u video-worker -n 50 --no-pager
```

To roll back: revert the bad commit on `prod` and push — the workflow re-runs and installs the previous binary.

---

## Manual deploy still works

During development, keep using:

```bash
bash redeploy.sh tau-worker
```

The CI path doesn't touch your laptop SSH key or interfere with manual deploys. CI just becomes the canonical way to ship to `prod`.

---

## Future hardening (not blocking)

- Restrict SSH ingress on the EC2 security group to GitHub Actions runner IP ranges (Microsoft publishes them: https://api.github.com/meta → `actions`).
- Rotate the CI key on a schedule (regenerate, update secret, replace in `authorized_keys`).
- Replace static keys with OIDC + IAM role assumption (`aws-actions/configure-aws-credentials`) once the EC2 has an instance profile — see `docs/PROD_BACKLOG.md`.
- Add a staging EC2 with its own `staging` branch + workflow before promoting changes to `prod`.
