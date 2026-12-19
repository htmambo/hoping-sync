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
find . -xdev -mindepth 1 -name '.*' -prune -o -printf '%y\0%P\0%D\0%s\0%i:%T@:%C@\0'
reply end

verify_root() {
    [[ $(stat -c '%d:%i' -- "$root") == "$identity" && $(realpath -e -- "$root") == "$root" ]] || fail '同步根目录已变更'
}

check_path() {
    [[ -n $1 && $1 != /* && $1 != .* && $1 != */.* && $1 != *//* && $1 != *$'\n'* && $1 != *$'\r'* ]] || fail '拒绝非法路径'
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
        cp --reflink=auto -- "$path" "$saved"
        verify "$saved" "$expected"
    fi
}

stage=''
cleanup() {
    if [[ $stage == .hoping-sync-stage-???????????? && -d $stage && ! -L $stage ]]; then
        find "$stage" -xdev -depth -delete
    fi
}
trap cleanup EXIT
while field operation; do
    verify_root
    case $operation in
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
            [[ -z $stage ]] || fail '重复暂存'
            stage=$(mktemp -d .hoping-sync-stage-XXXXXXXXXXXX)
            reply "$stage"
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
