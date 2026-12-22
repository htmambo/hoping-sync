set -euo pipefail
export LC_ALL=C
umask 077

fail() { printf '%s\n' "$1" >&2; exit 1; }
field() { IFS= read -r -d '' "$1"; }
reply() { printf '%s\0' "$@"; }

field root
[[ $root == /* && $root != / && $(realpath -e -- "$root") == "$root" ]] || fail '目录不存在或经过链接'
cd -P -- "$root"
exec 9< .
flock -n 9 || fail '另一客户端正在同步，请稍后重试'
identity=$(stat -c '%d:%i' .)
reply "$identity"
unbuffered=()
if command -v stdbuf >/dev/null; then unbuffered=(stdbuf -o0); fi
field version
field protocol
field cursor
field filters
[[ $(uname -s) == Linux ]] || fail 'NAS Agent 需要 Linux'
bin="$HOME/.local/bin"
agent="$bin/hoping-sync-agent"
state=${XDG_STATE_HOME:-"$HOME/.local/state"}/hoping-sync-agent
for directory in "$bin" "$state"; do
    directory=$(realpath -m -- "$directory")
    if [[ $root == "$directory" || $root == "$directory/"* || $directory == "$root/"* ]]; then
        fail '同步目录与 NAS Agent 的安装或状态目录重叠'
    fi
done
mkdir -p -- "$bin"
exec 8>> "$bin/.hoping-sync-agent.lock"
flock -w 60 8 || fail '另一客户端正在更新 NAS Agent，请稍后重试'
[[ ! -L $agent ]] || fail 'Agent 安装路径不能是符号链接'
install=missing
if [[ -e $agent ]]; then
    [[ -f $agent && -x $agent ]] || fail 'NAS Agent 无法执行，请检查安装路径和权限'
    info=$("$agent" --version 2>/dev/null) || info=''
    if [[ $info =~ ^hoping-sync-agent\ ([0-9]+\.[0-9]+\.[0-9]+)\ ([0-9]+)$ ]]; then
        installed=${BASH_REMATCH[1]}
        api=${BASH_REMATCH[2]}
        if [[ $installed == "$version" || $(printf '%s\n' "$version" "$installed" | sort -V | tail -1) == "$installed" ]]; then
            [[ $api == "$protocol" ]] || fail "NAS Agent $installed 协议不兼容，请更新客户端"
            install=''
        else
            install=$installed
        fi
    else
        install=unreadable
    fi
fi
if [[ -n $install ]]; then
    reply install "$(uname -m)" "$install"
    field size
    field checksum
    [[ $size =~ ^[1-9][0-9]*$ && $checksum =~ ^[0-9a-f]{64}$ ]] || fail '无效的 Agent 安装包信息'
    package=$(mktemp -- "$bin/.hoping-sync-agent.XXXXXXXXXXXX")
    trap 'rm -f -- "$package"' EXIT
    head -c "$size" > "$package"
    digest=$(sha256sum < "$package")
    [[ $(stat -c '%s' -- "$package") == "$size" && ${digest:0:64} == "$checksum" ]] || fail 'Agent 安装包校验失败'
    chmod 700 -- "$package"
    [[ $("$package" --version) == "hoping-sync-agent $version $protocol" ]] || fail 'Agent 版本不符或 NAS 系统无法运行该安装包'
    mv -T -- "$package" "$agent"
    trap - EXIT
fi
# Pin the checked executable across concurrent upgrades on other sync roots.
exec 7< "$agent"
exec 8>&-
reply ready
/proc/self/fd/7 changes "$root" "$cursor" "$filters" 9<&-
exec 7<&-
reply end

verify_root() {
    [[ $(stat -c '%d:%i' -- "$root") == "$identity" && $(realpath -e -- "$root") == "$root" ]] || fail '同步根目录已变更'
}

check_path() {
    [[ -n $1 && $1 != /* && $1 != *//* && $1 != *$'\n'* && $1 != *$'\r'* ]] || fail '拒绝非法路径'
    case /${1,,}/ in */./*|*/../*|*/.hoping-sync-*) fail '拒绝保留路径' ;; esac
}

check_real() {
    [[ ! -L $1 && $(realpath -m -- "$1") == "$root/$1" ]] || fail "路径已重定向：$1"
}

verify() {
    check_real "$1"
    if [[ $2 == - ]]; then
        [[ ! -e $1 ]] || fail "路径已出现：$1"
    else
        [[ -f $1 ]] || fail "文件已消失：$1"
        local digest
        digest=$(sha256sum < "$1")
        [[ ${digest:0:64} == "$2" ]] || fail "文件内容已改变：$1"
    fi
}

backup() {
    local folder=.hoping-sync-$1 batch
    check_real "$folder"
    mkdir -p -- "$folder"
    batch=$(mktemp -d -- "$folder/XXXXXXXXXXXX")
    saved=$batch/$path
    mkdir -p -- "${saved%/*}"
    if [[ $1 == trash ]]; then
        mv -T -- "$path" "$saved"
    else
        cp --reflink=auto --preserve=timestamps -- "$path" "$saved"
        verify "$saved" "$expected"
    fi
}

stage=''
cleanup() {
    if [[ $stage == .hoping-sync-stage ]]; then
        check_real "$stage"
        [[ ! -e $stage || -d $stage ]] || fail '暂存路径不是目录'
        if [[ -d $stage ]]; then
            find "$stage" -xdev -depth -delete
        fi
        stage=''
    fi
}
while field operation; do
    verify_root
    case $operation in
        times)
            while field path && [[ -n $path ]]; do
                field expected
                field modified
                check_path "$path"
                check_real "$path"
                [[ $modified =~ ^-?[0-9]+\.[0-9]{9}$ ]] || fail '时间戳无效'
                if [[ $expected == dir ]]; then
                    [[ -d $path ]] || fail "目录已变化：$path"
                else
                    [[ -f $path ]] || fail "文件已变化：$path"
                    read -r inode mtime _ mt _ ctime _ ct _ links < <(stat -c '%i %Y %y %Z %z %h' -- "$path")
                    mn=$((10#${mt#*.}))
                    cn=$((10#${ct#*.}))
                    [[ $links == 1 && $inode:$mtime:$mn:$ctime:$cn == "$expected" ]] || fail "文件已变化或存在硬链接：$path"
                fi
                touch -hcm -d "@$modified" -- "$path" || fail "无法设置修改时间：$path"
            done
            reply ok
            ;;
        hash)
            names=()
            while field path && [[ -n $path ]]; do
                check_path "$path"
                names+=("./$path")
            done
            "${unbuffered[@]}" sha256sum -z -- "${names[@]}"
            reply ok
            ;;
        stage)
            stage=.hoping-sync-stage
            check_real "$stage"
            [[ ! -e $stage || -d $stage ]] || fail '暂存路径不是目录'
            mkdir -p -- "$stage"
            reply "$stage"
            ;;
        finish)
            cleanup
            reply ok
            ;;
        rmdir)
            field path
            check_path "$path"
            check_real "$path"
            if [[ -e $path ]]; then
                rmdir --ignore-fail-on-non-empty -- "$path"
            fi
            if [[ -d $path ]]; then reply kept; else reply removed; fi
            ;;
        verify|trash|commit)
            field path
            field expected
            check_path "$path"
            verify "$path" "$expected"
            case $operation in
                verify) reply ok ;;
                trash) backup trash; reply "$saved" ;;
                commit)
                    field incoming
                    [[ -n $stage ]] || fail '没有暂存目录'
                    verify "$stage/$path" "$incoming"
                    if [[ $path == */* ]]; then mkdir -p -- "${path%/*}"; fi
                    check_real "$path"
                    if [[ $expected == - ]]; then
                        ln -T -- "$stage/$path" "$path"
                    else
                        backup versions
                        verify "$path" "$expected"
                        mv -T -- "$stage/$path" "$path"
                    fi
                    reply ok
                    ;;
            esac
            ;;
        *) fail '未知操作' ;;
    esac
done
