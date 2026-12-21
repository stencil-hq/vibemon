# macOS sandboxes

An Apple Silicon node can run macOS guests next to its Linux ones. They use the same E2B API, templates and [CI labels](ci.md), so Xcode builds and iOS simulator tests run in throwaway macOS VMs.

## Requirements

- An Apple Silicon Mac whose macOS is at least as new as the guest's.
- vmon built from source and signed with `hvf.entitlements` (`just release` does both), and the macOS guest agent beside it (`just agent-macos`).
- The user that runs `vmon serve` must be **logged in on the Mac**, with `vmon serve` started as a LaunchAgent of that session. Apple's framework does not start guests without the login session's keychain.
- To pause sandboxes with their memory, that session's **screen must stay unlocked**: macOS withholds the encryption key for saved guests while it is locked. A pause you ask for is then refused and the sandbox keeps running. An automatic pause at the timeout keeps the files only, and the sandbox boots fresh when it resumes. Everything else works with a locked screen.
- 8 GiB of memory for each guest that runs Xcode. macOS needs at least 4 GiB.

> [!IMPORTANT]
> Apple's macOS license allows two macOS VMs per Mac, for the purposes it lists, and has separate terms for leasing Macs to others. Read it before you offer macOS sandboxes outside your organization.

## Setup

1. **Prepare an image.** Start from an installed macOS disk: a stopped VM or cached image in [Tart](https://tart.run)'s layout (`disk.img`, `nvram.bin`, `config.json`). Its default account needs passwordless `sudo`. The command needs root, because the guest agent it adds must be owned by root:

   ```sh
   sudo vmon macos-image --from ~/.tart/vms/xcode --to /usr/local/share/vmon/macos-images/xcode --user admin
   ```

   It clones the disk, so on the same APFS volume it takes seconds and little space. The source is not changed. Only root may be able to change the directories above an image, which is why they are not kept in the node's data directory.

   > [!IMPORTANT]
   > Every team of the cluster can build from every image and read its whole disk. Keep signing certificates, accounts and tokens out of images.

2. **Give the node slots.** `--macos-slots` counts vmon's guests only. Leave one free if another tool runs a macOS VM on this Mac.

   ```sh
   vmon serve --role node --macos-slots 1 …
   ```

3. **Build a template** from the image, as any other template:

   ```python
   from e2b import Sandbox, Template

   template = (
       Template()
       .from_image("macos:xcode")
       .copy("app", "/Users/admin/app")
       .run_cmd("xcodebuild -version")
   )
   Template.build(template, "mac-xcode", cpu_count=4, memory_mb=8192)

   sbx = Sandbox.create("mac-xcode")
   print(sbx.commands.run("cd ~/app && swift test", timeout=600).stdout)
   ```

   The template's disk has the image's size, whatever the build asks for. The team's disk limit applies to all of it and is 20 GiB by default, so raise it first with `vmon admin set-limits <team> --max-disk-mb`.

A new Xcode version is a new image under a new name. Running sandboxes and existing templates keep theirs.

## Differences from Linux sandboxes

| | macOS sandboxes |
|---|---|
| Create | Always boots (about 10 s on an M1). There is no memory snapshot to fork from |
| Per node | At most two at once. Further creates get `503 sandbox_capacity_unavailable`, and CI jobs wait |
| Pause and resume | Only on the same Mac. Paused sandboxes are not uploaded to the object store, and node drains cannot move them |
| Snapshots | The disk only. Sandboxes made from one boot fresh |
| Fork | Refused, because memory cannot be copied. Snapshot the sandbox and create from that instead |
| Start command | Runs at every create and cold resume, which wait for its ready command (20 s without one) |
| Template builds | From `macos:<name>` or another macOS template. No Docker images and no layer cache |
| Template storage | Only on the Macs that built or copied a template, never in the object store |
| Paths | The root directory is read-only. Use `/Users`, `/tmp`, `/usr/local` or `/opt` |
| Default user | The image's account, not `user` |
| Volumes, bucket mounts, GPUs | Refused at create |
| Docker, nested VMs | Not available in the guest |
| Network rules | As for Linux sandboxes on a Mac node ([Networking](networking.md#macos-user-mode-nat)). Template builds reach the internet, but not private networks or the Mac itself |
| Sandbox logs | Empty. The guest agent logs to `/var/log/vmon-agent.log` inside the guest |
