# macOS sandboxes

An Apple Silicon node can run macOS guests next to its Linux ones. They use the same E2B API, templates and [CI labels](ci.md), so Xcode builds and iOS simulator tests run in throwaway macOS VMs.

## Requirements

- An Apple Silicon Mac whose macOS is at least as new as the guest's.
- `vmon` with the macOS guest agent `vmon-agent-macos` beside it, from a [release](../get-started/installation.md#macos) or built from source (`just release`, then `just profile=release agent-macos`).
- The user that runs `vmon serve` must be **logged in on the Mac**, with `vmon serve` started as a LaunchAgent of that session. Apple's framework does not start guests without the login session's keychain.
- Only if you want to pause sandboxes with their memory: that user's **screen lock must be off**, and the node started with `--macos-memory-pause`. Everything else works with a locked screen. [Screen lock and login](#screen-lock-and-login) compares the setups.
- 8 GiB of memory for each guest that runs Xcode. macOS needs at least 4 GiB.

> [!IMPORTANT]
> Apple's macOS license allows two macOS VMs per Mac, for the purposes it lists, and has separate terms for leasing Macs to others. Read it before you offer macOS sandboxes outside your organization.

## Setup

1. **Prepare an image.** Start from an installed macOS disk: a stopped VM or cached image in [Tart](https://tart.run)'s layout (`disk.img`, `nvram.bin`, `config.json`). Its default account needs passwordless `sudo`. The command needs root, because the guest agent it adds must be owned by root:

   ```sh
   sudo vmon macos-image --from ~/.tart/vms/xcode --to /usr/local/share/vmon/macos-images/xcode --user admin
   ```

   The last part of `--to` is the image's name: at most 64 letters, digits, `.`, `-` and `_`, not starting with `.` or ending in `.partial`. The disk must hold a single macOS installation.

   It clones the disk, so on the same APFS volume it takes seconds and little space. The source is not changed; its files must be plain files that belong to the owner of their directory. Only root may be able to change the directories above an image, which is why they are not kept in the node's data directory. If the command is killed, it can leave a `<name>.<random>.partial` directory behind, with its disk still attached. Detach the disk (`hdiutil info`, then `sudo hdiutil detach <device>`) and delete the directory.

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

## Screen lock and login

macOS refuses to restore a guest's saved memory while the screen of the user that runs `vmon serve` is locked. A sandbox saved with its memory then stays paused, with nothing lost, until someone unlocks the Mac. So there are two setups:

| | Screen lock on (default) | Screen lock off and `--macos-memory-pause` |
|---|---|---|
| Creates, CI jobs, disk snapshots | Work | Work |
| Pause with memory | Refused with a `400`, and the sandbox keeps running | Processes continue where they were. About 10 s to pause and 6 s to resume on an M1 |
| Automatic pause at the timeout | Keeps the files only. The sandbox boots fresh when it resumes | Keeps the memory too |
| Pause without memory (`memory: false`) | Works. The sandbox boots fresh when it resumes | Works |
| Someone at the Mac's keyboard, or with Screen Sharing access | Needs the user's password | Has the session of the user that runs vmon |

Keep the lock on unless you need memory pauses. CI jobs never do. With the lock off, the display may still sleep: waking it does not ask for a password. Do not set `--macos-memory-pause` on a Mac whose screen locks, because its paused sandboxes would then wait for someone to unlock it.

**With the lock off**, whoever reaches the screen can read the node's [cluster secret](admin.md), which gives control of the whole cluster, and the disks and saved memory of every sandbox on this Mac. If you choose it:

- Run vmon as a standard user of its own, not an administrator, with nothing else in its account.
- Keep the Mac in a locked room, and limit Screen Sharing to people who may control the cluster.
- Turn the lock off before the screen locks: `sysadminctl -screenLock off -password -`, as that user. It does not open a screen that is already locked. That takes the password at the screen, or a restart with automatic login.

**After a restart** the node is offline until its user logs in:

- **Automatic login** brings the node back by itself, with the screen open until it first locks. macOS then keeps the user's password on disk, where root can recover it (`/etc/kcpassword`), and it needs FileVault off.
- **FileVault on** protects the disk of a stolen Mac, but someone has to log in after every restart.

## Differences from Linux sandboxes

| | macOS sandboxes |
|---|---|
| Create | Always boots (about 10 s on an M1). There is no memory snapshot to fork from |
| Per node | At most two at once. Further creates get `503 sandbox_capacity_unavailable`, and CI jobs wait |
| Pause and resume | Only on the same Mac. Paused sandboxes are not uploaded to the object store, and node drains cannot move them |
| Snapshots | The disk only. Sandboxes made from one boot fresh |
| Fork | Refused, because memory cannot be copied. Snapshot the sandbox and create from that instead |
| Start command | Runs at every create and cold resume, which wait up to 4 minutes for its ready command (20 s without one) |
| Template builds | From `macos:<name>` or another macOS template. No Docker images and no layer cache |
| Template storage | Only on the Macs that built or copied a template, never in the object store |
| Paths | The root directory is read-only. Use `/Users`, `/tmp`, `/usr/local` or `/opt` |
| Default user | The image's account, not `user` |
| `nohup` | Does not work, because commands run outside a login session. `nohup cmd &` returns success but never starts `cmd`. Use `cmd </dev/null >cmd.log 2>&1 &`, which keeps running after its command ends |
| Volumes, bucket mounts, GPUs | Refused at create |
| Docker, nested VMs | Not available in the guest |
| Network rules | As for Linux sandboxes on a Mac node ([Networking](networking.md#macos-user-mode-nat)). Template builds reach the internet, but not private networks or the Mac itself |
| Guest reboot | The sandbox keeps running, with its files, token and default user. Processes are gone, and the start command does not run again |
| File watching | In a watch over more than 4,096 entries, writes to a file that stays open are reported only when it is closed. All watches of a sandbox together cover at most 524,288 files and directories; a watch that needs more fails with an error |
| Sandbox logs | Empty. The guest agent logs to `/var/log/vmon-agent.log` inside the guest |
