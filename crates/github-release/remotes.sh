# The two remotes of a release, sourced by the publish jobs that put one on
# GitHub (crates/go/weida/publish.sh, crates/swift/weida/release.sh): the
# forge, the private repository where the tags are made, and GitHub, where
# consumers read the tags and fetch the assets (decision 0050). Definitions
# only, so a dry run sources it too and contacts neither. Each token reaches
# git through a credential helper that reads it from the environment, never
# through a command line: FORGEJO_RELEASE_TOKEN (the bot zeughaus,
# write:repository) and GITHUB_RELEASE_TOKEN (a fine-grained token of
# tuco86/weida, Contents read and write).

forge_url=https://git.doodleshnookie.net/tuco86/weida.git
github_url=https://github.com/tuco86/weida.git

forge_git() {
    git -c credential.helper= \
        -c 'credential.helper=!f() { echo username=token; echo "password=$FORGEJO_RELEASE_TOKEN"; }; f' "$@"
}

github_git() {
    git -c credential.helper= \
        -c 'credential.helper=!f() { echo username=x-access-token; echo "password=$GITHUB_RELEASE_TOKEN"; }; f' "$@"
}

# remote_ref <git> <url> <ref>: the object <ref> names on the remote, empty
# when the remote has no such ref.
remote_ref() {
    rr_out=$("$1" ls-remote "$2" "$3") || return 1
    printf '%s\n' "$rr_out" | awk -v ref="$3" '$2 == ref { print $1 }'
}

# forge_tag <tag>: the object of the tag <tag> on the forge, fetched into
# this repository, once it is checked to tag HEAD, the commit the job built.
forge_tag() {
    forge_git fetch --quiet --no-tags "$forge_url" "refs/tags/$1" || return 1
    ft_commit=$(git rev-parse 'FETCH_HEAD^{commit}')
    if [ "$ft_commit" != "$(git rev-parse HEAD)" ]; then
        echo "the forge's tag $1 is on $ft_commit, not on HEAD $(git rev-parse HEAD), which this job built" >&2
        return 1
    fi
    git rev-parse FETCH_HEAD
}

# push_tag <git> <url> <tag> <object>: makes the remote's tag <tag> name
# <object>, which this repository has: pushed when the remote has no such
# tag, left when it names <object> already (a rerun, or the other publish job
# pushed it, maybe at the same time), refused when it names another object:
# a published tag never moves.
push_tag() {
    pt_have=$(remote_ref "$1" "$2" "refs/tags/$3") || return 1
    if [ -z "$pt_have" ]; then
        if "$1" push --quiet "$2" "$4:refs/tags/$3"; then
            echo "pushed $3 ($4) to $2"
            return 0
        fi
        pt_have=$(remote_ref "$1" "$2" "refs/tags/$3") || return 1
    fi
    if [ "$pt_have" = "$4" ]; then
        echo "$3 is on $2 already ($4)"
        return 0
    fi
    echo "$2 has the tag $3 as ${pt_have:-nothing}, not $4: a published tag never moves" >&2
    return 1
}
