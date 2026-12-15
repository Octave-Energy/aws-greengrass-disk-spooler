# AWS IoT Greengrass Disk Spooler Component

### *Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.*

#### *SPDX-License-Identifier: Apache-2.0*
<br>

<img src="https://img.shields.io/badge/OS-linux%20%7C%20windows-blue??style=flat&logo=Linux&logoColor=b0c0c0&labelColor=363D44" alt="Operating systems"/>

<br>

The AWS IoT Greengrass Disk Spooler Component (aws.greengrass.DiskSpooler) offers persistent storage option when Greengrass device is offline. Messages destined to AWS IoT Core are queued in-memory on the device by default. Deploy this plugin component and configure the [Greengrass Nucleus component](https://github.com/aws-greengrass/aws-greengrass-nucleus) to persist messages across device power cycles. 

## Requirements

AWS IoT Greengrass Nucleus component version `2.11.0` or greater must be installed. 

## Installation
Deploy this component and customize the following configuration parameters of the Greengrass Nucleus component:

```
    mqtt:
        spooler:
          storageType: Disk
          pluginName: "aws.greengrass.DiskSpooler"
```

## More Resources

- Please visit [Disk Spooler](https://docs.aws.amazon.com/greengrass/v2/developerguide/disk-spooler-component.html) for full documentation of the component. 
- Interested in contributing to this project? Please see [Contributing](CONTRIBUTING.md).
- Need to report a security issue? Please see [Security](CONTRIBUTING.md#security-issue-notifications).

## Development

This is the Octave fork of
[aws-greengrass/aws-greengrass-disk-spooler](https://github.com/aws-greengrass/aws-greengrass-disk-spooler).
Day-to-day work and releases use **`main`** on
`Octave-Energy/aws-greengrass-disk-spooler` (`origin`). AWS upstream is the
`upstream` remote — do **not** use GitHub’s “Sync fork” button.

```shell
# remotes
git remote -v
# origin    git@github.com:Octave-Energy/aws-greengrass-disk-spooler.git
# upstream  git@github.com:aws-greengrass/aws-greengrass-disk-spooler.git

# code style validation
JAVA_HOME=/Library/Java/JavaVirtualMachines/jdk-1.8.jdk/Contents/Home mvn validate

# packaging
JAVA_HOME=/Library/Java/JavaVirtualMachines/jdk-1.8.jdk/Contents/Home mvn package
```

### Sync AWS upstream into Octave `main`

```shell
git fetch upstream
git checkout -b sync/upstream-main origin/main
git merge upstream/main   # or: git rebase upstream/main (prefer merge for reviewability)
# resolve conflicts, run mvn verify, then:
gh pr create --base main --head sync/upstream-main \
  --title "chore: sync upstream aws-greengrass-disk-spooler" \
  --body "Merge latest AWS upstream \`main\` into Octave \`main\`."
```

### Release (preferred)

1. Ensure this repository can read Actions variables `AWS_DEFAULT_REGION`,
   `AWS_DEV_ENV_ROLE`, and `AWS_PROD_ENV_ROLE` (org delivery variables shared with
   other Octave workload repos, or the same ARNs set as repository variables).
2. In GitHub Actions, run **Release** on `main` with version `N.N.N-octave`
   (for example `1.3.0-octave`).
3. The workflow updates `gdk-config.json`, runs Maven verify, publishes with
   `gdk component build` / `gdk component publish` to DEV then PROD, and creates
   the matching GitHub tag and Release.
4. To re-publish an existing version to Greengrass without recreating the GitHub
   Release, dispatch **Release** with `publish_only=true`.

Component versions use the `-octave` suffix. Fleet pins in `octave-ibems`
(`deployment/generate_greengrass_deployment.py`) are updated in a separate PR
when rolling out a new component version.

### Manual local publish (emergency)

```shell
# Greengrass component build
JAVA_HOME=/Library/Java/JavaVirtualMachines/jdk-1.8.jdk/Contents/Home gdk component build

# Greengrass component publication to AWS
JAVA_HOME=/Library/Java/JavaVirtualMachines/jdk-1.8.jdk/Contents/Home gdk component publish
```