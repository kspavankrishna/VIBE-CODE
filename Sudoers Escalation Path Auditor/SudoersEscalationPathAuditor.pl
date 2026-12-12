#!/usr/bin/env perl
use strict;
use warnings;
use 5.016;

use Getopt::Long qw(GetOptionsFromArray);
use File::Basename qw(basename dirname);
use Fcntl qw(:mode);
use File::Temp qw(tempdir);
use JSON::PP ();
use Sys::Hostname ();

our $VERSION = '1.0.0';

use constant MAX_INCLUDE_DEPTH => 128;
use constant MAX_SYMLINK_HOPS  => 40;
use constant MAX_ALIAS_DEPTH   => 64;

my %SEV_RANK  = (info => 0, low => 1, medium => 2, high => 3, critical => 4);
my @SEV_ORDER = qw(critical high medium low info);

my %TAG_EFFECT = (
    NOPASSWD    => [ nopasswd  => 1 ], PASSWD      => [ nopasswd  => 0 ],
    NOEXEC      => [ noexec    => 1 ], EXEC        => [ noexec    => 0 ],
    SETENV      => [ setenv    => 1 ], NOSETENV    => [ setenv    => 0 ],
    INTERCEPT   => [ intercept => 1 ], NOINTERCEPT => [ intercept => 0 ],
    FOLLOW      => [ follow    => 1 ], NOFOLLOW    => [ follow    => 0 ],
    LOG_INPUT   => [ log_input => 1 ], NOLOG_INPUT => [ log_input => 0 ],
    LOG_OUTPUT  => [ log_output => 1 ], NOLOG_OUTPUT => [ log_output => 0 ],
    MAIL        => [ mail => 1 ], NOMAIL => [ mail => 0 ],
);
my %OPTION_NAMES = map { $_ => 1 }
    qw(CWD CHROOT ROLE TYPE TIMEOUT NOTBEFORE NOTAFTER APPARMOR_PROFILE PRIVS LIMITPRIVS);
my %ALIAS_KIND = (
    User_Alias => 'user', Runas_Alias => 'runas', Host_Alias => 'host',
    Cmnd_Alias => 'cmnd', Cmd_Alias   => 'cmnd',
);
my $DIGEST_RE = qr/^sha(?:224|256|384|512)$/;
my $ALIAS_RE  = qr/^[A-Z][A-Z0-9_]*$/;

my %CODE_TITLE = (
    SUDO000 => 'Sudoers syntax error',
    SUDO001 => 'Unrestricted command grant',
    SUDO002 => 'Allowed command can spawn a shell',
    SUDO003 => 'Allowed command can write arbitrary files',
    SUDO004 => 'Allowed command can read arbitrary files',
    SUDO005 => 'Wildcard in command arguments',
    SUDO006 => 'Command path matches more than one binary',
    SUDO007 => 'Negated command used as a blocklist',
    SUDO008 => 'Caller controlled environment reaches the command',
    SUDO009 => 'Allowed binary or script is writable by a non root user',
    SUDO010 => 'Allowed binary is missing from a writable location',
    SUDO011 => 'Authentication disabled by Defaults',
    SUDO012 => 'Runas list excludes root by negation',
    SUDO013 => 'Installed sudo version has a known escalation bug',
    SUDO014 => 'Sudoers file or directory permissions are unsafe',
    SUDO015 => 'Include directive problem',
    SUDO016 => 'Multi step escalation chain to root',
    SUDO017 => 'Alias problem',
    SUDO018 => 'Credential cache widened',
    SUDO019 => 'Commands run without a pseudo terminal',
    SUDO020 => 'No secure_path set',
    SUDO021 => 'Interpreter resolves code from the caller directory',
);

# Each entry: class, mode, why. Modes:
#   interp  runs code given as an argument or script path
#   args    dangerous only when arguments are open or wildcarded
#   always  interactive editor or pager, escapes whatever the arguments
#   pager   pages output through less for some subcommands
my %RISKY;
sub _risk {
    my ($class, $mode, $why, @names) = @_;
    $RISKY{$_} = { class => $class, mode => $mode, why => $why, name => $_ } for @names;
}
_risk('shell', 'interp', 'is an interpreter, so any argument the caller picks becomes code running as the target',
    qw(sh bash dash zsh ksh mksh csh tcsh fish ash busybox perl python python2 python3 ruby lua luajit php node nodejs
       tclsh wish irb deno bun pwsh rscript Rscript julia ansible-playbook));
_risk('shell', 'args', 'can start another program chosen through its arguments',
    qw(env nice nohup timeout stdbuf taskset ionice chroot setsid xargs flock strace ltrace script expect socat time
       watch unshare nsenter sudo su runuser setpriv capsh find awk gawk mawk nawk make gcc cc clang tar zip rsync ssh
       scp sed ssh-keygen openvt start-stop-daemon systemd-run service pkexec tcpdump nmap mysql mariadb sqlite3
       crontab dmesg busctl));
_risk('shell', 'always', 'opens an editor, pager or interactive prompt where !sh or an equivalent runs a shell',
    qw(vi vim vim.basic vim.tiny nvim view vimdiff rvim ex ed emacs nano pico less more pg most man mail mailx mutt
       ftp gdb psql tmux screen visudo vipw vigr));
_risk('shell', 'pager', 'pipes output through a pager, and the pager accepts !sh', qw(systemctl journalctl git));
_risk('container', 'args', 'talks to a root owned container daemon, and a container with / bind mounted is root on the host',
    qw(docker podman nerdctl ctr crictl lxc lxd runc buildah));
_risk('pkg', 'args', 'installs packages whose install scripts run as the target user',
    qw(apt apt-get aptitude dpkg yum dnf rpm zypper pacman apk snap flatpak pip pip3 npm yarn pnpm gem cargo composer
       cpan cpanm easy_install));
_risk('write', 'args', 'can create or overwrite any file the target can write, such as /etc/sudoers.d or authorized_keys',
    qw(cp mv tee dd install ln chmod chown chgrp truncate rm shred wget curl setfacl chattr cpio mount umount));
_risk('account', 'args', 'changes accounts, passwords or group membership, which is a direct path to uid 0',
    qw(passwd chpasswd usermod useradd adduser groupmod gpasswd chsh chfn newusers));
_risk('read', 'args', 'can print any file the target can read, such as /etc/shadow or private keys',
    qw(cat head tail base64 base32 xxd od hexdump strings diff grep egrep fgrep sort uniq cut nl fold comm tac rev
       column jq file date openssl 7z zcat gzip bzip2 xz zstd));

my %PAGER_CHECK = (
    systemctl  => sub { return 0 if grep { $_ eq '--no-pager' } @_;
                        return scalar grep { /^(?:status|show|cat|edit|help|list-\S*|log-\S*|-h|--help)$/ } @_ },
    journalctl => sub { return !grep { $_ eq '--no-pager' } @_ },
    git        => sub { return 0 if grep { $_ eq '--no-pager' } @_;
                        return scalar grep { /^(?:log|show|diff|help|blame|branch|grep|shortlog|reflog|tag|-p|--paginate)$/ } @_ },
);

my %DANGEROUS_ENV = map { $_ => 1 } qw(
    LD_PRELOAD LD_LIBRARY_PATH LD_AUDIT GCONV_PATH LOCPATH PYTHONPATH PYTHONHOME PYTHONSTARTUP PERL5LIB PERLLIB PERL5OPT
    RUBYLIB RUBYOPT NODE_OPTIONS NODE_PATH BASH_ENV ENV SHELLOPTS PS4 IFS JAVA_TOOL_OPTIONS _JAVA_OPTIONS CLASSPATH
    GIT_SSH_COMMAND GIT_EXEC_PATH GIT_CONFIG_GLOBAL PAGER SYSTEMD_PAGER MANPAGER GIT_PAGER LESSOPEN EDITOR VISUAL
    HOME PATH
);

my @KNOWN_CVES = (
    { id => 'CVE-2021-3156',  ranges => [ [ '1.8.2', '1.8.31p2' ], [ '1.9.0', '1.9.5p1' ] ], needs => 'always',
      why => 'heap overflow in sudoedit -s argument handling, any local user gets root, no sudoers rule needed' },
    { id => 'CVE-2019-14287', ranges => [ [ '1.0.0', '1.8.27' ] ], needs => 'runas_exclusion',
      why => 'a runas list of ALL with !root lets the user run as uid -1, which sudo maps to root' },
    { id => 'CVE-2023-22809', ranges => [ [ '1.8.0', '1.9.12p1' ] ], needs => 'sudoedit',
      why => 'sudoedit trusts extra file names smuggled through SUDO_EDITOR, VISUAL or EDITOR after --' },
    { id => 'CVE-2025-32462', ranges => [ [ '1.8.8', '1.9.17' ] ], needs => 'host_specific',
      why => 'sudo -h lets a user list and run rules written for another host in a shared sudoers file' },
    { id => 'CVE-2025-32463', ranges => [ [ '1.9.14', '1.9.17' ] ], needs => 'always',
      why => 'sudo -R loads nsswitch.conf from a user controlled chroot, any local user gets root' },
);

# ---------------------------------------------------------------- context

sub new_ctx {
    my (%o) = @_;
    my $root = defined $o{root} ? $o{root} : '/';
    $root =~ s{/+\z}{} unless $root eq '/';
    my $hostname = $o{hostname} // (Sys::Hostname::hostname() =~ s/\..*//r);
    return {
        root         => $root,
        host         => $o{host},
        hostname     => $hostname,
        no_fs        => $o{no_fs} ? 1 : 0,
        sudo_version => $o{sudo_version},
        files        => [],
        findings     => [],
        aliases      => { user => {}, runas => {}, host => {}, cmnd => {} },
        alias_loc    => {},
        rules        => [],
        defaults     => [],
        uid_name     => {}, name_uid => {}, user_gid => {},
        gid_name     => {}, group_members => {},
        path_cache   => {},
        seen_finding => {},
        seen_alias_warn => {},
        features     => { runas_exclusion => 0, sudoedit => 0, host_specific => 0 },
        parse_errors => 0,
        fatal        => undef,
    };
}

sub real_path {
    my ($ctx, $p) = @_;
    return $p if $ctx->{root} eq '/' || $p eq '-';
    return $ctx->{root} . $p;
}

sub add_finding {
    my ($ctx, %f) = @_;
    $f{severity} //= 'medium';
    $f{title}    //= $CODE_TITLE{ $f{code} } // $f{code};
    $f{targets}  //= [];
    my $key = join "\x1f", map { ref $_ eq 'ARRAY' ? join(',', @$_) : ($_ // '') }
        @f{qw(code file line principal targets command detail)};
    return if $ctx->{seen_finding}{$key}++;
    push @{ $ctx->{findings} }, \%f;
    return \%f;
}

# ---------------------------------------------------------------- identity data

sub load_identity {
    my ($ctx, $passwd_file, $group_file) = @_;
    if (!defined $passwd_file && !$ctx->{no_fs}) { $passwd_file = real_path($ctx, '/etc/passwd') }
    if (!defined $group_file  && !$ctx->{no_fs}) { $group_file  = real_path($ctx, '/etc/group') }
    if (defined $passwd_file && open my $fh, '<', $passwd_file) {
        while (my $l = <$fh>) {
            chomp $l;
            next if $l =~ /^\s*(?:#|$)/;
            my ($name, undef, $uid, $gid) = split /:/, $l, 5;
            next unless defined $gid && $uid =~ /^\d+$/;
            $ctx->{uid_name}{$uid} //= $name;
            $ctx->{name_uid}{$name} = $uid;
            $ctx->{user_gid}{$name} = $gid;
        }
        close $fh;
    }
    if (defined $group_file && open my $fh, '<', $group_file) {
        while (my $l = <$fh>) {
            chomp $l;
            next if $l =~ /^\s*(?:#|$)/;
            my ($name, undef, $gid, $members) = split /:/, $l, 4;
            next unless defined $gid && $gid =~ /^\d+$/;
            $ctx->{gid_name}{$gid} //= $name;
            $ctx->{group_gid}{$name} = $gid;
            $ctx->{group_members}{$name} = { map { $_ => 1 } grep { length } split /,/, ($members // '') };
        }
        close $fh;
    }
    return;
}

sub user_name  { my ($ctx, $uid) = @_; return $ctx->{uid_name}{$uid} // "uid $uid" }
sub group_name { my ($ctx, $gid) = @_; return $ctx->{gid_name}{$gid} // "gid $gid" }

sub groups_of_user {
    my ($ctx, $user) = @_;
    my %g;
    for my $grp (keys %{ $ctx->{group_members} }) {
        $g{$grp} = 1 if $ctx->{group_members}{$grp}{$user};
    }
    my $gid = $ctx->{user_gid}{$user};
    if (defined $gid && defined $ctx->{gid_name}{$gid}) { $g{ $ctx->{gid_name}{$gid} } = 1 }
    return sort keys %g;
}

sub is_root_name {
    my ($ctx, $name) = @_;
    return 1 if $name eq 'root' || $name eq 'ALL' || $name eq '#0';
    return 1 if $name =~ /^#(?:-1|4294967295)$/;
    my $uid = $ctx->{name_uid}{$name};
    return 1 if defined $uid && $uid == 0;
    return 0;
}

# ---------------------------------------------------------------- filesystem checks

sub nonroot_writer {
    my ($ctx, $st) = @_;
    my ($mode, $uid, $gid) = ($st->[2], $st->[4], $st->[5]);
    return 'owned by ' . user_name($ctx, $uid) if $uid != 0;
    return 'world writable' if $mode & S_IWOTH;
    return 'writable by group ' . group_name($ctx, $gid) if ($mode & S_IWGRP) && $gid != 0;
    return;
}

# Walks every component of an in-image absolute path, following symlinks the
# way the kernel would, and reports anything a non root account could swap.
sub audit_path {
    my ($ctx, $path) = @_;
    return { exists => 1, reasons => [], skipped => 1 } if $ctx->{no_fs};
    return $ctx->{path_cache}{$path} if $ctx->{path_cache}{$path};
    my @reasons;
    my @todo = grep { length } split m{/}, $path;
    my $cur  = '';
    my $hops = 0;
    my $exists = 1;
    my @final_st;
    while (@todo) {
        my $comp = shift @todo;
        next if $comp eq '.';
        if ($comp eq '..') { $cur =~ s{/[^/]*\z}{}; next }
        my $dir  = $cur eq '' ? '/' : $cur;
        my $next = "$cur/$comp";
        my @dst  = lstat real_path($ctx, $dir);
        my @nst  = lstat real_path($ctx, $next);
        if (@dst) {
            my $w = nonroot_writer($ctx, \@dst);
            if ($w) {
                my $sticky_protects = ($dst[2] & S_ISVTX) && @nst && $nst[4] == 0 && $dst[4] == 0;
                push @reasons, "directory $dir is $w" unless $sticky_protects;
            }
        }
        if (!@nst) { $exists = 0; last }
        if (S_ISLNK($nst[2])) {
            if (++$hops > MAX_SYMLINK_HOPS) { push @reasons, "too many symlinks under $path"; $exists = 0; last }
            my $target = readlink real_path($ctx, $next);
            if (!defined $target) { $exists = 0; last }
            unshift @todo, grep { length } split m{/}, $target;
            $cur = '' if $target =~ m{^/};
            next;
        }
        $cur = $next;
        @final_st = @nst;
    }
    if ($exists && @final_st) {
        my $w = nonroot_writer($ctx, \@final_st);
        push @reasons, (S_ISDIR($final_st[2]) ? 'directory' : 'file') . " $cur is $w" if $w;
    }
    my %seen;
    my $r = { exists => $exists, reasons => [ grep { !$seen{$_}++ } @reasons ], resolved => $cur };
    $ctx->{path_cache}{$path} = $r;
    return $r;
}

# ---------------------------------------------------------------- lexing

sub read_logical_lines {
    my ($real, $display) = @_;
    my $fh;
    if ($real eq '-') { $fh = \*STDIN }
    else { open $fh, '<', $real or return (undef, "$!") }
    my (@out, $buf, $start);
    my $ln = 0;
    while (my $l = <$fh>) {
        $ln++;
        $l =~ s/\r?\n\z//;
        if (defined $buf) { $buf .= ' ' . $l } else { $buf = $l; $start = $ln }
        if ($buf =~ /(\\+)\z/ && length($1) % 2 == 1) { chop $buf; next }
        push @out, { text => $buf, file => $display, line => $start };
        undef $buf;
    }
    push @out, { text => $buf, file => $display, line => $start } if defined $buf;
    close $fh unless $real eq '-';
    return (\@out, undef);
}

sub strip_comment {
    my ($s) = @_;
    my ($inq, $prev) = (0, ' ');
    for (my $i = 0; $i < length $s; $i++) {
        my $c = substr $s, $i, 1;
        if ($c eq '\\') { $i++; $prev = 'x'; next }
        if ($c eq '"')  { $inq = !$inq; $prev = $c; next }
        if (!$inq && $c eq '#' && $prev =~ /[\s,=:(!]/) {
            my $rest = substr $s, $i + 1;
            if ($rest !~ /^-?\d/) { return substr $s, 0, $i }
        }
        $prev = $c;
    }
    return $s;
}

sub tokenize {
    my ($s) = @_;
    my @t;
    my ($i, $n, $ws) = (0, length $s, 1);
    while ($i < $n) {
        my $c = substr $s, $i, 1;
        if ($c =~ /\s/) { $ws = 1; $i++; next }
        if ($c =~ /[,=:()!]/) {
            push @t, { k => $c, ws => $ws };
            $ws = 0;
            $i++;
            if ($c eq ':' && @t >= 2 && $t[-2]{k} eq 'w' && $t[-2]{v} =~ $DIGEST_RE) {
                $i++ while $i < $n && substr($s, $i, 1) =~ /\s/;
                my $d = '';
                while ($i < $n && substr($s, $i, 1) =~ m{[A-Za-z0-9+/=]}) { $d .= substr $s, $i, 1; $i++ }
                push @t, { k => 'w', v => $d, ws => 1, q => 0, wild => 0 };
            }
            next;
        }
        my ($w, $q, $wild) = ('', 0, 0);
        while ($i < $n) {
            $c = substr $s, $i, 1;
            if ($c eq '\\' && $i + 1 < $n) { $w .= substr $s, $i + 1, 1; $i += 2; next }
            if ($c eq '"') {
                $q = 1;
                $i++;
                while ($i < $n && substr($s, $i, 1) ne '"') {
                    if (substr($s, $i, 1) eq '\\' && $i + 1 < $n) { $i++ }
                    $w .= substr $s, $i, 1;
                    $i++;
                }
                die "unterminated quoted string\n" if $i >= $n;
                $i++;
                next;
            }
            last if $c =~ /[\s,=:()]/;
            $wild = 1 if $c =~ /[*?\[]/;
            $w .= $c;
            $i++;
        }
        push @t, { k => 'w', v => $w, ws => $ws, q => $q, wild => $wild };
        $ws = 0;
    }
    return \@t;
}

# ---------------------------------------------------------------- parsing

sub _peek   { my ($p, $o) = @_; return $p->{t}[ $p->{i} + ($o // 0) ] }
sub _is     { my ($tok, $k) = @_; return $tok && $tok->{k} eq $k }
sub _isword { my ($tok) = @_; return $tok && $tok->{k} eq 'w' }
sub _expect {
    my ($p, $k, $what) = @_;
    my $tok = _peek($p);
    die "expected '$k' $what, found " . _describe($tok) . "\n" unless _is($tok, $k);
    $p->{i}++;
    return $tok;
}
sub _describe {
    my ($tok) = @_;
    return 'end of line' unless $tok;
    return $tok->{k} eq 'w' ? "'$tok->{v}'" : "'$tok->{k}'";
}

sub parse_name_list {
    my ($p, $what) = @_;
    my @items;
    while (1) {
        my $neg = 0;
        while (_is(_peek($p), '!')) { $neg ^= 1; $p->{i}++ }
        my $w = _peek($p);
        die "expected a $what, found " . _describe($w) . "\n" unless _isword($w);
        $p->{i}++;
        push @items, { neg => $neg, v => $w->{v} };
        if (_is(_peek($p), ',')) { $p->{i}++; next }
        last;
    }
    return \@items;
}

sub parse_cmnd_spec {
    my ($p, $inh, $alias_mode) = @_;
    my %opt;
    unless ($alias_mode) {
        if (_is(_peek($p), '(')) {
            $p->{i}++;
            my ($ru, $rg);
            if (!_is(_peek($p), ':') && !_is(_peek($p), ')')) { $ru = parse_name_list($p, 'runas user') }
            if (_is(_peek($p), ':')) {
                $p->{i}++;
                $rg = parse_name_list($p, 'runas group') unless _is(_peek($p), ')');
            }
            _expect($p, ')', 'to close the runas list');
            $inh->{runas} = { users => $ru, groups => $rg };
        }
        while (_isword(_peek($p)) && $OPTION_NAMES{ _peek($p)->{v} } && _is(_peek($p, 1), '=')) {
            my $name = _peek($p)->{v};
            $p->{i} += 2;
            my $v = _peek($p);
            die "expected a value for $name\n" unless _isword($v);
            $p->{i}++;
            $opt{$name} = $v->{v};
        }
        while (_isword(_peek($p)) && $TAG_EFFECT{ _peek($p)->{v} } && _is(_peek($p, 1), ':')) {
            my ($k, $val) = @{ $TAG_EFFECT{ _peek($p)->{v} } };
            $inh->{tags}{$k} = $val;
            $p->{i} += 2;
        }
    }
    my $neg = 0;
    while (_is(_peek($p), '!')) { $neg ^= 1; $p->{i}++ }
    my @digests;
    while (_isword(_peek($p)) && _peek($p)->{v} =~ $DIGEST_RE && _is(_peek($p, 1), ':')) {
        my $alg = _peek($p)->{v};
        $p->{i} += 2;
        my $d = _peek($p);
        die "expected a digest value after $alg\n" unless _isword($d) && length $d->{v};
        $p->{i}++;
        push @digests, "$alg:$d->{v}";
        if (_is(_peek($p), ',') && _isword(_peek($p, 1)) && _peek($p, 1)->{v} =~ $DIGEST_RE) { $p->{i}++ }
    }
    my $first = _peek($p);
    die "expected a command, found " . _describe($first) . "\n" unless _isword($first);
    $p->{i}++;
    my @args;
    while (_isword(_peek($p))) { push @args, _peek($p); $p->{i}++ }
    my $args;
    if (!@args) { $args = undef }
    elsif (@args == 1 && $args[0]{q} && $args[0]{v} eq '') { $args = '' }
    else { $args = join ' ', map { $_->{v} } @args }
    return {
        neg       => $neg,
        cmd       => $first->{v},
        cmd_wild  => $first->{wild},
        args      => $args,
        argv      => [ map { $_->{v} } @args ],
        args_wild => (grep { $_->{wild} } @args) ? 1 : 0,
        digests   => \@digests,
        runas     => $inh->{runas},
        tags      => { %{ $inh->{tags} } },
        options   => \%opt,
    };
}

sub parse_cmnd_list {
    my ($p, $alias_mode) = @_;
    my %inh = (runas => undef, tags => {});
    my @specs;
    while (1) {
        push @specs, parse_cmnd_spec($p, \%inh, $alias_mode);
        if (_is(_peek($p), ',')) { $p->{i}++; next }
        last;
    }
    return \@specs;
}

sub parse_user_spec {
    my ($ctx, $text, $loc) = @_;
    my $p = { t => tokenize($text), i => 0 };
    my $users = parse_name_list($p, 'user or group');
    my @hostspecs;
    while (1) {
        my $hosts = parse_name_list($p, 'host');
        _expect($p, '=', 'after the host list');
        my $cmnds = parse_cmnd_list($p, 0);
        push @hostspecs, { hosts => $hosts, cmnds => $cmnds };
        if (_is(_peek($p), ':')) { $p->{i}++; next }
        last;
    }
    die "unexpected " . _describe(_peek($p)) . " after the command list\n" if _peek($p);
    push @{ $ctx->{rules} }, { users => $users, hostspecs => \@hostspecs, %$loc };
    return;
}

sub parse_alias_line {
    my ($ctx, $keyword, $rest, $loc) = @_;
    my $kind = $ALIAS_KIND{$keyword};
    my $p = { t => tokenize($rest), i => 0 };
    while (1) {
        my $name = _peek($p);
        die "expected an alias name, found " . _describe($name) . "\n" unless _isword($name);
        die "alias name '$name->{v}' must be upper case letters, digits and underscores\n"
            unless $name->{v} =~ $ALIAS_RE && $name->{v} ne 'ALL';
        $p->{i}++;
        _expect($p, '=', "after alias $name->{v}");
        my $list = $kind eq 'cmnd' ? parse_cmnd_list($p, 1) : parse_name_list($p, "$kind alias member");
        if (my $prev = $ctx->{alias_loc}{$kind}{ $name->{v} }) {
            add_finding($ctx, code => 'SUDO017', severity => 'low', %$loc,
                detail => "$keyword $name->{v} is defined again; the first definition at $prev->{file}:$prev->{line} wins in visudo and the duplicate is an error in newer sudo",
                fix    => 'Remove one of the definitions.');
        }
        else {
            $ctx->{aliases}{$kind}{ $name->{v} } = $list;
            $ctx->{alias_loc}{$kind}{ $name->{v} } = $loc;
        }
        if (_is(_peek($p), ':')) { $p->{i}++; next }
        last;
    }
    die "unexpected " . _describe(_peek($p)) . " in alias definition\n" if _peek($p);
    return;
}

sub split_top {
    my ($s, $sep) = @_;
    my (@parts, $cur, $inq);
    $cur = '';
    for (my $i = 0; $i < length $s; $i++) {
        my $c = substr $s, $i, 1;
        if ($c eq '\\' && $i + 1 < length $s) { $cur .= $c . substr($s, $i + 1, 1); $i++; next }
        if ($c eq '"') { $inq = !$inq; $cur .= $c; next }
        if (!$inq && $c eq $sep) { push @parts, $cur; $cur = ''; next }
        $cur .= $c;
    }
    die "unterminated quoted string in Defaults\n" if $inq;
    push @parts, $cur;
    return @parts;
}

sub unquote {
    my ($v) = @_;
    return $v unless defined $v;
    $v =~ s/^\s+|\s+$//g;
    if ($v =~ /^"(.*)"$/s) { $v = $1; $v =~ s/\\(.)/$1/g }
    else { $v =~ s/\\(.)/$1/g }
    return $v;
}

sub parse_defaults {
    my ($ctx, $text, $loc) = @_;
    my ($type, $binding, $params) = ('', undef, undef);
    if ($text =~ /^Defaults([:@>!])\s*((?:\\.|[^\s,\\])+(?:\s*,\s*(?:\\.|[^\s,\\])+)*)\s+(.*)$/s) {
        ($type, $binding, $params) = ($1, $2, $3);
    }
    elsif ($text =~ /^Defaults\s+(.*)$/s) { $params = $1 }
    else { die "malformed Defaults line\n" }
    my @bind;
    if (defined $binding) {
        for my $b (split_top($binding, ',')) {
            $b =~ s/^\s+|\s+$//g;
            my $neg = 0;
            while ($b =~ s/^!\s*//) { $neg ^= 1 }
            push @bind, { neg => $neg, v => unquote($b) };
        }
    }
    for my $raw (split_top($params, ',')) {
        next if $raw =~ /^\s*$/;
        $raw =~ /^\s*(!*)\s*([A-Za-z_][A-Za-z0-9_]*)\s*(?:(\+=|-=|=)\s*(.*?))?\s*$/s
            or die "cannot parse Defaults setting '$raw'\n";
        my ($bangs, $name, $op, $val) = ($1, $2, $3, $4);
        push @{ $ctx->{defaults} }, {
            type => $type, binding => \@bind, neg => length($bangs) % 2,
            name => $name, op => $op, value => unquote($val), %$loc,
        };
    }
    return;
}

# ---------------------------------------------------------------- loading

sub check_sudoers_perms {
    my ($ctx, $display, $is_dir) = @_;
    return if $ctx->{no_fs} || $display eq '-';
    my @st = stat real_path($ctx, $display);
    return unless @st;
    my $w = nonroot_writer($ctx, \@st);
    return unless $w;
    add_finding($ctx, code => 'SUDO014', severity => 'high', file => $display, line => 0,
        detail => $is_dir
            ? "include directory $display is $w; that account can delete or rename rule files, removing Defaults hardening or negations"
            : "$display is $w; sudo refuses to load such a file, and until it is fixed the account can stage rule changes",
        fix => $is_dir ? "chown root:root $display && chmod 0750 $display" : "chown root:root $display && chmod 0440 $display");
    return;
}

sub resolve_include {
    my ($ctx, $raw, $from) = @_;
    my $path = unquote($raw);
    $path =~ s/%h/$ctx->{hostname}/g;
    $path =~ s/%%/%/g;
    if ($path !~ m{^/}) {
        my $base = $from eq '-' ? '.' : dirname($from);
        $path = "$base/$path";
    }
    return $path;
}

sub load_file {
    my ($ctx, $display, $depth, $stack, $from_loc) = @_;
    my %loc = $from_loc ? %$from_loc : (file => $display, line => 0);
    if ($depth > MAX_INCLUDE_DEPTH) {
        add_finding($ctx, code => 'SUDO015', severity => 'medium', %loc,
            detail => "include depth passed " . MAX_INCLUDE_DEPTH . " at $display; sudo stops here too",
            fix => 'Flatten the include chain.');
        return 0;
    }
    if (grep { $_ eq $display } @$stack) {
        add_finding($ctx, code => 'SUDO015', severity => 'medium', %loc,
            detail => "include cycle: " . join(' -> ', @$stack, $display),
            fix => 'Remove the include that points back up the chain.');
        return 0;
    }
    my ($lines, $err) = read_logical_lines(real_path($ctx, $display), $display);
    if (!$lines) {
        if ($depth == 0) { $ctx->{fatal} = "cannot read $display: $err"; return 0 }
        add_finding($ctx, code => 'SUDO015', severity => 'low', %loc,
            detail => "included file $display cannot be read: $err",
            fix => 'Remove the include or restore the file.');
        return 0;
    }
    push @{ $ctx->{files} }, $display;
    check_sudoers_perms($ctx, $display, 0);
    my @stack2 = (@$stack, $display);
    for my $ll (@$lines) {
        my %here = (file => $ll->{file}, line => $ll->{line});
        my $text = $ll->{text};
        if ($text =~ /^\s*[#@](include|includedir)\s+(.+?)\s*$/) {
            my ($kind, $arg) = ($1, $2);
            my $target = resolve_include($ctx, $arg, $display);
            if ($kind eq 'include') {
                load_file($ctx, $target, $depth + 1, \@stack2, \%here);
            }
            else {
                my $dh;
                if (!opendir $dh, real_path($ctx, $target)) {
                    add_finding($ctx, code => 'SUDO015', severity => 'info', %here,
                        detail => "include directory $target does not exist or is unreadable",
                        fix => 'Create it with mode 0750 owned by root, or remove the directive.');
                    next;
                }
                check_sudoers_perms($ctx, $target, 1);
                my @names = sort grep { !/~\z/ && !/\./ } readdir $dh;
                closedir $dh;
                for my $n (@names) {
                    my $f = "$target/$n";
                    next unless -f real_path($ctx, $f);
                    load_file($ctx, $f, $depth + 1, \@stack2, \%here);
                }
            }
            next;
        }
        $text = strip_comment($text);
        next if $text =~ /^\s*$/;
        $text =~ s/^\s+|\s+$//g;
        my $ok = eval {
            if ($text =~ /^Defaults(?:\b|[:@>!])/) { parse_defaults($ctx, $text, \%here) }
            elsif ($text =~ /^(User_Alias|Runas_Alias|Host_Alias|Cmnd_Alias|Cmd_Alias)\s+(.*)$/s) {
                parse_alias_line($ctx, $1, $2, \%here);
            }
            else { parse_user_spec($ctx, $text, \%here) }
            1;
        };
        if (!$ok) {
            my $e = $@ // 'unknown error';
            chomp $e;
            $ctx->{parse_errors}++;
            add_finding($ctx, code => 'SUDO000', severity => 'high', %here, command => $text,
                detail => "$e. sudo refuses to run with a syntax error, and this auditor skipped the line",
                fix => 'Fix the line and validate with visudo -c -f <file>.');
        }
    }
    return 1;
}

# ---------------------------------------------------------------- alias expansion

sub expand_names {
    my ($ctx, $kind, $items, $loc, $depth, $seen) = @_;
    $depth //= 0;
    $seen  //= {};
    my @out;
    for my $it (@$items) {
        my $v = $it->{v};
        if ($v ne 'ALL' && $v =~ $ALIAS_RE) {
            my $def = $ctx->{aliases}{$kind}{$v};
            if ($def) {
                if ($seen->{$v} || $depth > MAX_ALIAS_DEPTH) {
                    add_finding($ctx, code => 'SUDO017', severity => 'medium', %$loc,
                        detail => "alias $v refers back to itself", fix => 'Break the alias cycle.');
                    next;
                }
                for my $sub (expand_names($ctx, $kind, $def, $loc, $depth + 1, { %$seen, $v => 1 })) {
                    push @out, { %$sub, neg => $sub->{neg} ^ $it->{neg} };
                }
                next;
            }
            if (!$ctx->{seen_alias_warn}{"$kind:$v"}++) {
                add_finding($ctx, code => 'SUDO017', severity => 'low', %$loc,
                    detail => "$v looks like a " . ucfirst($kind) . "_Alias but none is defined, so it is treated as a literal name",
                    fix => 'Define the alias or use the real name in lower case.');
            }
        }
        push @out, { neg => $it->{neg}, v => $v };
    }
    return @out;
}

sub expand_cmnds {
    my ($ctx, $specs, $loc, $depth, $seen) = @_;
    $depth //= 0;
    $seen  //= {};
    my @out;
    for my $s (@$specs) {
        my $v = $s->{cmd};
        if ($v ne 'ALL' && $v =~ $ALIAS_RE && !defined $s->{args}) {
            my $def = $ctx->{aliases}{cmnd}{$v};
            if ($def) {
                if ($seen->{$v} || $depth > MAX_ALIAS_DEPTH) {
                    add_finding($ctx, code => 'SUDO017', severity => 'medium', %$loc,
                        detail => "Cmnd_Alias $v refers back to itself", fix => 'Break the alias cycle.');
                    next;
                }
                for my $sub (expand_cmnds($ctx, $def, $loc, $depth + 1, { %$seen, $v => 1 })) {
                    push @out, { %$sub, neg => $sub->{neg} ^ $s->{neg}, runas => $s->{runas},
                                 tags => $s->{tags}, options => $s->{options}, via => $v };
                }
                next;
            }
            if (!$ctx->{seen_alias_warn}{"cmnd:$v"}++) {
                add_finding($ctx, code => 'SUDO017', severity => 'medium', %$loc,
                    detail => "$v looks like a Cmnd_Alias but none is defined; sudo will reject the file",
                    fix => 'Define the Cmnd_Alias.');
            }
        }
        push @out, { %$s };
    }
    return @out;
}

sub positive_atoms {
    my (@atoms) = @_;
    my %neg = map { $_->{v} => 1 } grep { $_->{neg} } @atoms;
    my %seen;
    return grep { !$neg{$_} && !$seen{$_}++ } map { $_->{v} } grep { !$_->{neg} } @atoms;
}

sub host_matches {
    my ($ctx, $atoms) = @_;
    return 1 unless defined $ctx->{host};
    my $h = $ctx->{host};
    my $short = $h =~ s/\..*//r;
    my $match = sub {
        my ($v) = @_;
        return 1 if $v eq 'ALL' || $v eq $h || $v eq $short;
        return 2 if $v =~ m{^\+|/|^\d+\.\d+|:} || $v =~ /[*?\[]/;
        return 0;
    };
    my $pos = 0;
    for my $a (@$atoms) {
        my $m = $match->($a->{v});
        next unless $m;
        return 0 if $a->{neg} && $m == 1;
        $pos = 1 if !$a->{neg};
    }
    return $pos;
}

# ---------------------------------------------------------------- Defaults evaluation

sub principal_in {
    my ($ctx, $principal, $atoms) = @_;
    my $in = 0;
    my @groups = $principal =~ /^%/ ? () : groups_of_user($ctx, $principal);
    for my $a (@$atoms) {
        my $v = $a->{v};
        my $m = $v eq 'ALL' || $v eq $principal || ($v =~ /^%:?(.+)$/ && grep { $_ eq $1 } @groups);
        next unless $m;
        return 0 if $a->{neg};
        $in = 1;
    }
    return $in;
}

sub effective_defaults {
    my ($ctx, $principal, $target, $cmd) = @_;
    my $key = join "\x1f", map { $_ // '' } $principal, $target, $cmd;
    return $ctx->{eff_cache}{$key} if $ctx->{eff_cache}{$key};
    my %e = (env_reset => 1, setenv => 0, authenticate => 1, noexec => 0, intercept => 0,
             runas_default => 'root', env_keep => {}, sudoedit_checkdir => 1);
    my %prio = ('' => 0, '@' => 1, ':' => 2, '>' => 3, '!' => 4);
    my @ordered = sort { $prio{ $a->{type} } <=> $prio{ $b->{type} } } @{ $ctx->{defaults} };
    for my $d (@ordered) {
        my $t = $d->{type};
        if ($t eq '@') {
            next unless host_matches($ctx, [ expand_names($ctx, 'host', $d->{binding}, $d) ]);
        }
        elsif ($t eq ':') {
            next unless defined $principal
                && principal_in($ctx, $principal, [ expand_names($ctx, 'user', $d->{binding}, $d) ]);
        }
        elsif ($t eq '>') {
            next unless defined $target;
            my @a = expand_names($ctx, 'runas', $d->{binding}, $d);
            next unless grep { !$_->{neg} && ($_->{v} eq $target || $_->{v} eq 'ALL') } @a;
        }
        elsif ($t eq '!') {
            next unless defined $cmd;
            my @c = expand_cmnds($ctx, [ map { { cmd => $_->{v}, neg => $_->{neg}, tags => {}, args => undef } } @{ $d->{binding} } ], $d);
            next unless grep { !$_->{neg} && ($_->{cmd} eq $cmd || $_->{cmd} eq 'ALL') } @c;
        }
        my $n = $d->{name};
        if ($n eq 'env_keep') {
            my @vals = grep { length } split /\s+/, ($d->{value} // '');
            if (!defined $d->{op} || $d->{op} eq '=') { $e{env_keep} = { map { $_ => 1 } @vals } }
            elsif ($d->{op} eq '+=') { $e{env_keep}{$_} = 1 for @vals }
            elsif ($d->{op} eq '-=') { delete $e{env_keep}{$_} for @vals }
            $e{env_keep} = {} if $d->{neg};
        }
        elsif (defined $d->{op}) { $e{$n} = $d->{value} }
        else { $e{$n} = $d->{neg} ? 0 : 1 }
    }
    return $ctx->{eff_cache}{$key} = \%e;
}

sub dangerous_kept_vars {
    my ($keep) = @_;
    my @hit;
    for my $k (sort keys %$keep) {
        if ($k =~ /[*?]/) {
            (my $re = quotemeta $k) =~ s/\\\*/.*/g;
            $re =~ s/\\\?/./g;
            push @hit, grep { /^$re$/ } sort keys %DANGEROUS_ENV;
        }
        elsif ($DANGEROUS_ENV{$k}) { push @hit, $k }
    }
    my %s;
    return grep { !$s{$_}++ } @hit;
}

# ---------------------------------------------------------------- command classification

sub lookup_risky {
    my ($base) = @_;
    return $RISKY{$base} if $RISKY{$base};
    (my $b = $base) =~ s/[\d.]+\z//;
    return $RISKY{$b} if length $b && $RISKY{$b};
    return;
}

sub severity_for {
    my ($class, $root) = @_;
    my %root_sev  = (shell => 'critical', container => 'critical', pkg => 'critical', write => 'critical',
                     account => 'critical', read => 'high');
    my %other_sev = (shell => 'medium', container => 'critical', pkg => 'medium', write => 'medium',
                     account => 'medium', read => 'low');
    return $root ? $root_sev{$class} : $other_sev{$class};
}

sub downgrade {
    my ($sev) = @_;
    my %d = (critical => 'high', high => 'medium', medium => 'low', low => 'info', info => 'info');
    return $d{$sev};
}

my %CLASS_CODE = (shell => 'SUDO002', container => 'SUDO002', pkg => 'SUDO002', account => 'SUDO003',
                  write => 'SUDO003', read => 'SUDO004');

sub classify {
    my ($ctx, $atom, $eff, $root_target) = @_;
    my @issues;
    my $cmd  = $atom->{cmd};
    my $args = $atom->{args};
    my $open = !defined $args || $atom->{args_wild};
    my $edge_sev = sub { severity_for($_[0], $root_target) };

    if ($cmd eq 'ALL') {
        push @issues, { code => 'SUDO001', class => 'all', edge => 1,
            severity => $root_target ? ($atom->{_nopasswd} ? 'high' : 'info') : 'info',
            why => $atom->{_nopasswd}
                ? 'any command with no password, so anything running as this account (a CI job, an agent, a compromised shell) is root'
                : 'any command after a password prompt; this is a normal admin grant, listed so the reachability table is complete',
            fix => $atom->{_nopasswd}
                ? 'Drop NOPASSWD, or replace ALL with the exact commands the account needs.'
                : 'Keep it if this account is meant to be an administrator.' };
        return @issues;
    }

    if ($cmd eq 'sudoedit') {
        $ctx->{features}{sudoedit} = 1;
        if ($atom->{args_wild}) {
            push @issues, { code => 'SUDO005', class => 'write', edge => 0,
                severity => $eff->{sudoedit_checkdir} ? 'medium' : 'high',
                why => 'sudoedit with a wildcard path can match files reached through directories the caller controls'
                    . ($eff->{sudoedit_checkdir} ? '' : ', and sudoedit_checkdir is turned off'),
                fix => 'List each editable file by full path.' };
        }
        if (!$ctx->{no_fs}) {
            for my $f (grep { m{^/} && !/[*?\[]/ } @{ $atom->{argv} || [] }) {
                my $r = audit_path($ctx, $f);
                next unless @{ $r->{reasons} };
                push @issues, { code => 'SUDO009', class => 'write', edge => 0,
                    severity => $eff->{sudoedit_checkdir} ? 'low' : 'high',
                    why => "sudoedit target $f: " . join('; ', @{ $r->{reasons} })
                        . ($eff->{sudoedit_checkdir} ? '. sudoedit_checkdir should refuse it, so expect the rule to fail rather than leak' : ''),
                    fix => 'Move the file somewhere only root can write.' };
            }
        }
        return @issues;
    }

    if ($cmd !~ m{^/}) {
        push @issues, { code => 'SUDO006', class => 'shell', edge => 0, severity => 'medium',
            why => "command '$cmd' is not a full path; sudo rejects it, so the rule does nothing until someone fixes it in a hurry",
            fix => 'Use the absolute path to the binary.' };
        return @issues;
    }

    if ($cmd =~ m{/\z}) {
        my $r = audit_path($ctx, $cmd);
        my $writable = @{ $r->{reasons} };
        push @issues, { code => 'SUDO006', class => 'shell', edge => 1,
            severity => $writable ? severity_for('shell', $root_target) : ($root_target ? 'high' : 'medium'),
            why => "grants every binary in $cmd, including ones added later"
                . ($writable ? ': ' . join('; ', @{ $r->{reasons} }) : ''),
            fix => 'Name each command explicitly.' };
        return @issues;
    }

    if ($atom->{cmd_wild}) {
        push @issues, { code => 'SUDO006', class => 'shell', edge => 1,
            severity => $root_target ? 'high' : 'medium',
            why => "the wildcard in $cmd matches every binary that fits the pattern, today and after the next package install",
            fix => 'Replace the glob with explicit paths.' };
    }

    my $base = basename($cmd);
    my $risk = $atom->{cmd_wild} ? undef : lookup_risky($base);
    my $noexec = $atom->{tags}{noexec} // ($eff->{noexec} || $eff->{intercept} || $atom->{tags}{intercept});

    if ($risk) {
        my ($class, $mode) = @{$risk}{qw(class mode)};
        my $hit = 0;
        my $why = "$base $risk->{why}";
        if ($mode eq 'always') { $hit = 1 }
        elsif ($mode eq 'pager') {
            $hit = $open || $PAGER_CHECK{ $risk->{name} }->(@{ $atom->{argv} });
            $why .= ' with these arguments' if !$open && $hit;
        }
        elsif ($mode eq 'args') { $hit = $open }
        elsif ($mode eq 'interp') {
            if ($open) { $hit = 1 }
            else { push @issues, interpreter_literal_issues($ctx, $atom, $base, $root_target) }
        }
        if ($hit) {
            $why .= defined $args ? ' (the argument pattern is a wildcard, and * also matches spaces and extra flags)' : ' (no arguments are pinned)'
                if $mode ne 'always' && $open;
            my $sev = $edge_sev->($class);
            my $edge = 1;
            if ($class eq 'read') { $edge = 0 }
            if ($noexec && $class eq 'shell' && $mode ne 'interp') {
                $sev = downgrade($sev);
                $why .= '. NOEXEC blocks the exec, but the tool still runs with the target identity and can usually write files';
            }
            elsif ($noexec && $mode eq 'interp') {
                $why .= '. NOEXEC does not help here, the interpreter can open and write files itself';
            }
            push @issues, { code => $CLASS_CODE{$class}, class => $class, edge => $edge, severity => $sev,
                why => $why, root_edge => $class eq 'container' ? 1 : 0,
                fix => $mode eq 'always'
                    ? "Use sudoedit for editing, or a wrapper script that runs $base non interactively with fixed arguments."
                    : "Pin the exact arguments, for example \"$cmd <fixed args>\", or wrap the task in a root owned script." };
        }
    }
    elsif ($atom->{args_wild}) {
        push @issues, { code => 'SUDO005', class => 'args', edge => 0,
            severity => $root_target ? 'medium' : 'low',
            why => "the argument pattern '$args' is a glob; in sudoers * matches spaces and slashes, so a caller can add options or ../ paths",
            fix => 'Pin the arguments, or move the validation into a root owned wrapper that checks its input.' };
    }

    if (!$atom->{cmd_wild}) {
        my $r = audit_path($ctx, $cmd);
        if (@{ $r->{reasons} }) {
            my $digest = @{ $atom->{digests} || [] };
            push @issues, { code => $r->{exists} ? 'SUDO009' : 'SUDO010', class => 'shell', edge => $digest ? 0 : 1,
                severity => $digest ? 'low' : severity_for('shell', $root_target),
                why => ($r->{exists} ? "$cmd can be replaced: " : "$cmd does not exist and can be created: ")
                    . join('; ', @{ $r->{reasons} })
                    . ($digest ? '. The digest pin stops a swapped binary from running, so this is a denial of service, not an escalation' : ''),
                fix => "Make $cmd and every directory above it owned by root and not group or world writable." };
        }
        elsif (!$r->{exists} && !$r->{skipped}) {
            push @issues, { code => 'SUDO010', class => 'none', edge => 0, severity => 'info',
                why => "$cmd does not exist on this host; the rule is dead until a package installs it",
                fix => 'Remove the rule or install the binary.' };
        }
    }

    my @kept = grep { /^(?:LD_|GCONV|PYTHON|PERL|RUBY|NODE_|BASH_ENV$|ENV$|JAVA|_JAVA)/ } dangerous_kept_vars($eff->{env_keep});
    if (@kept) {
        push @issues, { code => 'SUDO008', class => 'shell', edge => 1, silent => 1,
            severity => severity_for('shell', $root_target), why => 'env_keep passes ' . join(', ', @kept), fix => '' };
    }

    my $setenv = $atom->{tags}{setenv} // $eff->{setenv};
    if ($setenv) {
        push @issues, { code => 'SUDO008', class => 'shell', edge => 1, severity => severity_for('shell', $root_target),
            why => 'SETENV (or Defaults setenv) lets the caller pass LD_PRELOAD, PYTHONPATH and friends on the sudo command line, which turns any dynamically linked or scripted command into a shell',
            fix => 'Remove SETENV and the setenv default; keep only the variables the command needs with env_keep.' };
    }
    return @issues;
}

sub interpreter_literal_issues {
    my ($ctx, $atom, $base, $root_target) = @_;
    my @argv = @{ $atom->{argv} };
    my @issues;
    my $is_python = $base =~ /^python/;
    my $isolated  = grep { /^-[a-zA-Z]*[IP]/ } @argv;
    my ($inline, $module, $script) = (0, 0, undef);
    for (my $i = 0; $i < @argv; $i++) {
        my $a = $argv[$i];
        if ($a =~ /^-[a-zA-Z]*[ce]$/ || $a eq '-E' && $base ne 'python') { $inline = 1; last }
        if ($is_python && $a =~ /^-[a-zA-Z]*m$/) { $module = 1; last }
        next if $a =~ /^-/;
        $script = $a;
        last;
    }
    if ($is_python && ($inline || $module) && !$isolated) {
        push @issues, { code => 'SUDO021', class => 'shell', edge => 1, severity => severity_for('shell', $root_target),
            why => "$base " . ($module ? '-m' : '-c') . " puts the current directory first on sys.path, and sudo keeps the caller's directory, so a planted module runs as the target",
            fix => "Add -I (isolated mode) or -P, or point at a root owned script by absolute path." };
    }
    if (defined $script) {
        if ($script !~ m{^/}) {
            push @issues, { code => 'SUDO021', class => 'shell', edge => 1, severity => severity_for('shell', $root_target),
                why => "script path '$script' is relative, so it is resolved against whatever directory the caller runs sudo from",
                fix => 'Use the absolute path of a root owned script.' };
        }
        else {
            my $r = audit_path($ctx, $script);
            if (@{ $r->{reasons} }) {
                push @issues, { code => 'SUDO009', class => 'shell', edge => 1, severity => severity_for('shell', $root_target),
                    why => "the script runs as the target but $script can be changed: " . join('; ', @{ $r->{reasons} }),
                    fix => "Make $script and its directories owned by root and not writable by anyone else." };
            }
        }
    }
    return @issues;
}

# ---------------------------------------------------------------- rule analysis

sub analyze_rules {
    my ($ctx) = @_;
    my @grants;
    my %full;        # principal => target => best auth level (2 nopasswd, 1 passwd)
    my %has_broad;   # principal => target => 1 when ALL, directory or glob path granted
    my @negations;

    for my $rule (@{ $ctx->{rules} }) {
        my %loc = (file => $rule->{file}, line => $rule->{line});
        my @principals = positive_atoms(expand_names($ctx, 'user', $rule->{users}, \%loc));
        for my $hs (@{ $rule->{hostspecs} }) {
            my @hatoms = expand_names($ctx, 'host', $hs->{hosts}, \%loc);
            $ctx->{features}{host_specific} = 1 if grep { $_->{v} ne 'ALL' } @hatoms;
            next unless host_matches($ctx, \@hatoms);
            for my $atom (expand_cmnds($ctx, $hs->{cmnds}, \%loc)) {
                my $runas = $atom->{runas};
                my (@targets, $group_only);
                if ($runas && $runas->{users}) {
                    my @ra = expand_names($ctx, 'runas', $runas->{users}, \%loc);
                    if ((grep { !$_->{neg} && $_->{v} eq 'ALL' } @ra) && (grep { $_->{neg} } @ra)) {
                        $ctx->{features}{runas_exclusion} = 1;
                        my @ex = map { $_->{v} } grep { $_->{neg} } @ra;
                        if (grep { is_root_name($ctx, $_) } @ex) {
                            add_finding($ctx, code => 'SUDO012', severity => 'high', %loc,
                                principal => join(',', @principals), command => cmd_text($atom),
                                detail => 'the runas list is ALL minus root; before sudo 1.8.28 (CVE-2019-14287) sudo -u#-1 runs as root, and on any version the account can still become every other user, including ones with sudo rights of their own',
                                fix => 'List the allowed runas users explicitly instead of excluding root.');
                        }
                    }
                    @targets = positive_atoms(@ra);
                }
                elsif ($runas && $runas->{groups}) { $group_only = 1 }
                for my $principal (@principals) {
                    my @t = $group_only ? ('(self)') : @targets;
                    if (!@t) { @t = (effective_defaults($ctx, $principal, undef, undef)->{runas_default}) }
                    for my $target (@t) {
                        my $eff = effective_defaults($ctx, $principal, $target, $atom->{cmd});
                        my $nopasswd = ($atom->{tags}{nopasswd} // 0) || !$eff->{authenticate} ? 1 : 0;
                        my $is_root = $target ne '(self)' && is_root_name($ctx, $target);
                        my %g = (principal => $principal, target => $target, atom => $atom, loc => \%loc,
                                 nopasswd => $nopasswd, root => $is_root, eff => $eff);
                        if ($atom->{neg}) { push @negations, \%g; next }
                        push @grants, \%g;
                        if ($atom->{cmd} eq 'ALL') {
                            my $lvl = $nopasswd ? 2 : 1;
                            $full{$principal}{$target} = $lvl if ($full{$principal}{$target} // 0) < $lvl;
                        }
                        $has_broad{$principal}{$target} = 1
                            if $atom->{cmd} eq 'ALL' || $atom->{cmd} =~ m{/\z} || $atom->{cmd_wild};
                    }
                }
            }
        }
    }

    for my $n (@negations) {
        my ($p, $t) = @{$n}{qw(principal target)};
        next unless $has_broad{$p}{$t} || $has_broad{$p}{ALL};
        add_finding($ctx, code => 'SUDO007', severity => $n->{root} ? 'high' : 'medium', %{ $n->{loc} },
            principal => $p, targets => [$t], command => '!' . cmd_text($n->{atom}),
            detail => 'a negated command does not stop a user who may run everything else: copying or symlinking the binary to another name, or running it through a shell or interpreter, goes straight past it',
            fix => 'Replace the broad grant with an explicit allowlist; never rely on ! entries to take power away.');
    }

    my @edges;
    for my $g (@grants) {
        my $atom = $g->{atom};
        local $atom->{_nopasswd} = $g->{nopasswd};
        for my $is (classify($ctx, $atom, $g->{eff}, $g->{root})) {
            my $sev = $is->{severity};
            my $detail = $is->{why};
            my $covered = $full{ $g->{principal} }{ $g->{target} } // $full{ $g->{principal} }{ALL} // 0;
            if ($is->{code} ne 'SUDO001' && $covered && ($covered == 2 || !$g->{nopasswd}) && $sev ne 'info') {
                $sev = 'info';
                $detail .= '. Redundant: this account already holds ALL for this target with the same or weaker authentication';
            }
            add_finding($ctx, code => $is->{code}, severity => $sev, %{ $g->{loc} },
                principal => $g->{principal}, targets => [ $g->{target} ], command => cmd_text($atom),
                nopasswd => $g->{nopasswd}, class => $is->{class}, detail => $detail, fix => $is->{fix},
                via_alias => $atom->{via}) unless $is->{silent};
            next unless $is->{edge} && $g->{target} ne '(self)';
            push @edges, { from => $g->{principal},
                           to => ($is->{root_edge} || $g->{target} eq 'ALL' ? 'root' : $g->{target}),
                           nopasswd => $g->{nopasswd}, file => $g->{loc}{file}, line => $g->{loc}{line},
                           command => cmd_text($atom), class => $is->{class} };
        }
    }
    return \@edges;
}

sub cmd_text {
    my ($a) = @_;
    my $s = $a->{cmd};
    $s .= defined $a->{args} ? ($a->{args} eq '' ? ' ""' : " $a->{args}") : '';
    return $s;
}

# ---------------------------------------------------------------- Defaults findings

sub scope_text {
    my ($d) = @_;
    return 'for every rule' if $d->{type} eq '';
    my %w = ('@' => 'on hosts', ':' => 'for users', '>' => 'when running as', '!' => 'for commands');
    return "$w{$d->{type}} " . join(',', map { ($_->{neg} ? '!' : '') . $_->{v} } @{ $d->{binding} });
}

sub analyze_defaults {
    my ($ctx) = @_;
    my $has_secure_path = 0;
    for my $d (@{ $ctx->{defaults} }) {
        my %loc = (file => $d->{file}, line => $d->{line});
        my $n = $d->{name};
        my $scope = scope_text($d);
        if ($n eq 'env_keep' && !$d->{neg} && (!defined $d->{op} || $d->{op} ne '-=')) {
            my %k = map { $_ => 1 } grep { length } split /\s+/, ($d->{value} // '');
            my @bad = dangerous_kept_vars(\%k);
            next unless @bad;
            my $loader = grep { /^(?:LD_|GCONV|PYTHON|PERL|RUBY|NODE_|BASH_ENV|ENV$|JAVA|_JAVA)/ } @bad;
            add_finding($ctx, code => 'SUDO008', severity => $loader ? 'critical' : 'high', %loc,
                command => "Defaults env_keep " . ($d->{op} // '=') . " \"$d->{value}\"",
                detail => "keeps " . join(', ', @bad) . " $scope; "
                    . ($loader ? 'a loader or interpreter variable runs caller code inside every permitted command'
                               : 'these variables steer pagers, editors, config lookup or PATH resolution inside the command'),
                fix => 'Remove these names from env_keep. If a tool needs configuration, set it in a root owned wrapper.');
        }
        elsif ($n eq 'env_reset' && $d->{neg}) {
            add_finding($ctx, code => 'SUDO008', severity => 'high', %loc, command => 'Defaults !env_reset',
                detail => "passes the caller's whole environment through $scope; only the compiled in env_delete list is stripped, and interpreter variables missing from it reach the command",
                fix => 'Restore env_reset and use env_keep for the few variables you need.');
        }
        elsif ($n eq 'setenv' && !$d->{neg} && !defined $d->{op}) {
            add_finding($ctx, code => 'SUDO008', severity => 'critical', %loc, command => 'Defaults setenv',
                detail => "every permitted command $scope accepts VAR=value on the sudo command line, including LD_PRELOAD",
                fix => 'Remove the setenv default.');
        }
        elsif ($n eq 'authenticate' && $d->{neg}) {
            add_finding($ctx, code => 'SUDO011', severity => 'high', %loc, command => 'Defaults !authenticate',
                detail => "no password is asked $scope, which makes every matching rule behave as NOPASSWD",
                fix => 'Remove !authenticate and use NOPASSWD only on the specific commands that need it.');
        }
        elsif ($n eq 'timestamp_timeout' && defined $d->{value} && $d->{value} =~ /^-?[\d.]+$/) {
            if ($d->{value} < 0) {
                add_finding($ctx, code => 'SUDO018', severity => 'medium', %loc, command => "Defaults timestamp_timeout=$d->{value}",
                    detail => "a negative timeout $scope means one password prompt grants sudo until reboot or sudo -k",
                    fix => 'Use a short timeout such as 5 minutes.');
            }
            elsif ($d->{value} > 60) {
                add_finding($ctx, code => 'SUDO018', severity => 'low', %loc, command => "Defaults timestamp_timeout=$d->{value}",
                    detail => "cached credentials last $d->{value} minutes $scope; any process in that session can reuse them",
                    fix => 'Lower it to 15 minutes or less.');
            }
        }
        elsif ($n eq 'timestamp_type' && defined $d->{value} && $d->{value} eq 'global') {
            add_finding($ctx, code => 'SUDO018', severity => 'medium', %loc, command => 'Defaults timestamp_type=global',
                detail => "one authenticated terminal unlocks sudo for every terminal and background job of the same user $scope",
                fix => 'Use the default tty timestamp type.');
        }
        elsif ($n eq 'use_pty' && $d->{neg}) {
            add_finding($ctx, code => 'SUDO019', severity => 'low', %loc, command => 'Defaults !use_pty',
                detail => "commands share the caller's terminal $scope, which exposes it to terminal input injection from a backgrounded root process",
                fix => 'Remove !use_pty.');
        }
        elsif ($n eq 'sudoedit_checkdir' && $d->{neg}) {
            add_finding($ctx, code => 'SUDO009', severity => 'medium', %loc, command => 'Defaults !sudoedit_checkdir',
                detail => "sudoedit will follow paths through user writable directories $scope",
                fix => 'Remove !sudoedit_checkdir.');
        }
        elsif ($n eq 'sudoedit_follow' && !$d->{neg} && !defined $d->{op}) {
            add_finding($ctx, code => 'SUDO009', severity => 'medium', %loc, command => 'Defaults sudoedit_follow',
                detail => "sudoedit follows symlinks $scope, so a link to /etc/shadow edits /etc/shadow",
                fix => 'Remove sudoedit_follow.');
        }
        $has_secure_path = 1 if $n eq 'secure_path' && !$d->{neg} && $d->{type} eq '';
    }
    if (!$has_secure_path && @{ $ctx->{rules} }) {
        add_finding($ctx, code => 'SUDO020', severity => 'low', file => $ctx->{files}[0] // '-', line => 0,
            detail => "no global secure_path, so permitted scripts that call tools by bare name search the caller's PATH",
            fix => 'Add Defaults secure_path="/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin".');
    }
    return;
}

# ---------------------------------------------------------------- versions

sub parse_version {
    my ($v) = @_;
    return unless defined $v && $v =~ /^(\d+)\.(\d+)(?:\.(\d+))?(?:p(\d+))?/;
    return [ $1, $2, $3 // 0, $4 // 0 ];
}

sub cmp_version {
    my ($a, $b) = @_;
    for my $i (0 .. 3) { my $c = $a->[$i] <=> $b->[$i]; return $c if $c }
    return 0;
}

sub analyze_version {
    my ($ctx) = @_;
    my $raw = $ctx->{sudo_version};
    return unless defined $raw;
    my $v = parse_version($raw);
    if (!$v) {
        add_finding($ctx, code => 'SUDO013', severity => 'info', file => '-', line => 0,
            detail => "could not parse sudo version '$raw'", fix => 'Pass a version like 1.9.15p5.');
        return;
    }
    for my $c (@KNOWN_CVES) {
        my $hit = grep { cmp_version($v, parse_version($_->[0])) >= 0 && cmp_version($v, parse_version($_->[1])) <= 0 } @{ $c->{ranges} };
        next unless $hit;
        my $applies = $c->{needs} eq 'always' || $ctx->{features}{ $c->{needs} };
        add_finding($ctx, code => 'SUDO013', severity => $applies ? 'critical' : 'low', file => '-', line => 0,
            command => "sudo $raw",
            detail => "$c->{id}: $c->{why}" . ($applies ? '' : '. This sudoers file does not use the affected feature, so it is latent'),
            fix => 'Upgrade sudo to the current distribution release.');
    }
    return;
}

# ---------------------------------------------------------------- reachability

sub analyze_reachability {
    my ($ctx, $edges) = @_;
    my %out;
    push @{ $out{ $_->{from} } }, $_ for @$edges;
    my %starts;
    for my $from (keys %out) {
        if ($from =~ /^%:?(.+)$/) {
            my @m = sort keys %{ $ctx->{group_members}{$1} || {} };
            my $gid = $ctx->{group_gid}{$1};
            push @m, grep { defined $gid && $ctx->{user_gid}{$_} == $gid } sort keys %{ $ctx->{user_gid} };
            if (@m) { $starts{$_} = 1 for @m } else { $starts{$from} = 1 }
        }
        elsif ($from ne 'ALL') { $starts{$from} = 1 }
    }
    my @report;
    for my $start (sort keys %starts) {
        next if is_root_name($ctx, $start);
        my %prev = ($start => undef);
        my @queue = ($start);
        my $found;
        while (@queue) {
            my $node = shift @queue;
            if ($node ne $start && is_root_name($ctx, $node)) { $found = $node; last }
            my @sources = ($node, 'ALL');
            push @sources, map { "%$_" } groups_of_user($ctx, $node) unless $node =~ /^%/;
            for my $src (@sources) {
                for my $e (@{ $out{$src} || [] }) {
                    my $to = $e->{to};
                    next if exists $prev{$to};
                    $prev{$to} = { node => $node, edge => $e, as => $src };
                    push @queue, $to;
                }
            }
        }
        next unless defined $found;
        my @path;
        for (my $n = $found; defined $prev{$n}; $n = $prev{$n}{node}) { unshift @path, { %{ $prev{$n} }, to => $n } }
        my $passwordless = !grep { !$_->{edge}{nopasswd} } @path;
        my $only_admin = @path == 1 && $path[0]{edge}{class} eq 'all' && !$passwordless;
        push @report, { principal => $start, steps => scalar @path, passwordless => $passwordless ? 1 : 0,
                        admin_grant => $only_admin ? 1 : 0,
                        path => [ map { { from => $_->{node}, via_principal => $_->{as}, to => $_->{to},
                                          command => $_->{edge}{command}, file => $_->{edge}{file},
                                          line => $_->{edge}{line}, nopasswd => $_->{edge}{nopasswd} ? 1 : 0 } } @path ] };
        if (@path >= 2) {
            my $chain = join ' -> ', $start, map { $_->{to} } @path;
            add_finding($ctx, code => 'SUDO016', severity => 'critical', file => $path[0]{edge}{file},
                line => $path[0]{edge}{line}, principal => $start, targets => [$found], command => $chain,
                nopasswd => $passwordless ? 1 : 0,
                detail => "no single rule gives $start root, but chaining them does: "
                    . join('; ', map { "as $_->{to} via $_->{edge}{command} ($_->{edge}{file}:$_->{edge}{line})" } @path),
                fix => 'Break the weakest link, usually the middle account\'s broad grant.');
        }
    }
    return \@report;
}

# ---------------------------------------------------------------- driver and output

sub audit {
    my (%o) = @_;
    my $ctx = new_ctx(%o);
    load_identity($ctx, $o{passwd_file}, $o{group_file});
    load_file($ctx, $o{file}, 0, [], undef);
    return $ctx if $ctx->{fatal};
    analyze_defaults($ctx);
    my $edges = analyze_rules($ctx);
    $ctx->{reachability} = analyze_reachability($ctx, $edges);
    analyze_version($ctx);
    my %ignore = map { $_ => 1 } @{ $o{ignore} || [] };
    $ctx->{findings} = [
        sort { $SEV_RANK{ $b->{severity} } <=> $SEV_RANK{ $a->{severity} }
               || ($a->{file} // '') cmp ($b->{file} // '') || ($a->{line} // 0) <=> ($b->{line} // 0)
               || $a->{code} cmp $b->{code} }
        grep { !$ignore{ $_->{code} } } @{ $ctx->{findings} }
    ];
    return $ctx;
}

sub counts {
    my ($ctx) = @_;
    my %c = map { $_ => 0 } @SEV_ORDER;
    $c{ $_->{severity} }++ for @{ $ctx->{findings} };
    return \%c;
}

sub render_text {
    my ($ctx, $min) = @_;
    my $c = counts($ctx);
    my @lines = ("Sudoers Escalation Path Auditor $VERSION",
        'Files: ' . join(', ', @{ $ctx->{files} }),
        sprintf('Rules: %d  Defaults: %d  Findings: %d (%s)', scalar @{ $ctx->{rules} }, scalar @{ $ctx->{defaults} },
            scalar @{ $ctx->{findings} }, join(', ', map { "$_ $c->{$_}" } grep { $c->{$_} } @SEV_ORDER) || 'none'),
        '');
    for my $f (@{ $ctx->{findings} }) {
        next if $SEV_RANK{ $f->{severity} } < $SEV_RANK{$min};
        push @lines, sprintf('%-8s %s %s', uc $f->{severity}, $f->{code}, $f->{title});
        push @lines, "  at       $f->{file}" . ($f->{line} ? ":$f->{line}" : '');
        if (defined $f->{principal}) {
            my $who = "  who      $f->{principal}";
            $who .= '  as ' . join(',', @{ $f->{targets} }) if @{ $f->{targets} };
            $who .= '  password ' . ($f->{nopasswd} ? 'not required' : 'required') if defined $f->{nopasswd};
            push @lines, $who;
        }
        push @lines, "  command  $f->{command}" if defined $f->{command};
        push @lines, "  via      Cmnd_Alias $f->{via_alias}" if defined $f->{via_alias};
        push @lines, "  why      $f->{detail}" if defined $f->{detail};
        push @lines, "  fix      $f->{fix}" if defined $f->{fix};
        push @lines, '';
    }
    my @r = @{ $ctx->{reachability} || [] };
    if (@r) {
        push @lines, 'Who reaches root';
        for my $r (sort { $a->{steps} <=> $b->{steps} || $a->{principal} cmp $b->{principal} } @r) {
            my $p = join ' -> ', $r->{principal}, map { $_->{to} } @{ $r->{path} };
            push @lines, sprintf('  %-20s %d step%s  %-13s %s%s', $r->{principal}, $r->{steps}, $r->{steps} == 1 ? ' ' : 's',
                $r->{passwordless} ? 'no password' : 'password', $p, $r->{admin_grant} ? '  (admin grant)' : '');
        }
        push @lines, '';
    }
    return join("\n", @lines) . "\n";
}

sub render_json {
    my ($ctx) = @_;
    my $json = JSON::PP->new->canonical->pretty;
    my @f = map {
        my %h = %$_;
        $h{nopasswd} = $h{nopasswd} ? JSON::PP::true : JSON::PP::false if exists $h{nopasswd} && defined $h{nopasswd};
        delete $h{$_} for grep { !defined $h{$_} } keys %h;
        \%h
    } @{ $ctx->{findings} };
    my @r = map {
        my %h = %$_;
        $h{passwordless} = $h{passwordless} ? JSON::PP::true : JSON::PP::false;
        $h{admin_grant}  = $h{admin_grant}  ? JSON::PP::true : JSON::PP::false;
        \%h
    } @{ $ctx->{reachability} || [] };
    return $json->encode({
        tool => 'SudoersEscalationPathAuditor', version => $VERSION,
        files => $ctx->{files}, summary => counts($ctx),
        rules => scalar @{ $ctx->{rules} }, findings => \@f, reach_root => \@r,
    });
}

sub usage {
    return <<"END";
Usage: SudoersEscalationPathAuditor.pl [options] [sudoers-file]

  -f, --file PATH         sudoers file to audit (default /etc/sudoers, - for stdin)
  -r, --root DIR          audit an unpacked image or chroot; includes and file checks resolve under DIR
      --host NAME         only evaluate rules whose host list matches NAME
      --hostname NAME     value used for %h in include paths (default: this host)
      --passwd-file PATH  passwd database for uid 0 detection and primary groups
      --group-file PATH   group database for %group membership and chains
      --no-fs             skip filesystem ownership and permission checks
      --sudo-version V    check V (for example 1.9.15p5) against known sudo CVEs; 'auto' runs sudo -V
      --format FMT        text (default) or json
      --min-severity SEV  hide text findings below SEV (default low)
      --fail-on SEV       exit 1 when a finding is at or above SEV (default high)
      --ignore CODES      comma separated finding codes to drop, for example SUDO020,SUDO019
      --self-test         run the built in parser and analysis tests
  -h, --help              show this help
  -V, --version           print the version

Exit codes: 0 clean, 1 findings at or above --fail-on, 2 usage, read or syntax error.
END
}

sub detect_sudo_version {
    my $out = `sudo -V 2>/dev/null`;
    return $1 if defined $out && $out =~ /Sudo version (\S+)/;
    return;
}

sub main {
    my (@argv) = @_;
    my %o = (format => 'text', fail_on => 'high', min_severity => 'low');
    my @ignore;
    my $ok = GetOptionsFromArray(\@argv,
        'f|file=s' => \$o{file}, 'r|root=s' => \$o{root}, 'host=s' => \$o{host}, 'hostname=s' => \$o{hostname},
        'passwd-file=s' => \$o{passwd_file}, 'group-file=s' => \$o{group_file}, 'no-fs' => \$o{no_fs},
        'sudo-version=s' => \$o{sudo_version}, 'format=s' => \$o{format}, 'fail-on=s' => \$o{fail_on},
        'min-severity=s' => \$o{min_severity}, 'ignore=s' => \@ignore, 'self-test' => \$o{self_test},
        'h|help' => \$o{help}, 'V|version' => \$o{version},
    );
    if (!$ok) { print STDERR usage(); return 2 }
    if ($o{help})    { print usage(); return 0 }
    if ($o{version}) { print "$VERSION\n"; return 0 }
    return self_test() if $o{self_test};
    $o{file} //= shift @argv // '/etc/sudoers';
    if (@argv) { print STDERR "unexpected arguments: @argv\n"; return 2 }
    for my $k (qw(fail_on min_severity)) {
        if (!exists $SEV_RANK{ $o{$k} }) { print STDERR "invalid severity '$o{$k}'\n"; return 2 }
    }
    if ($o{format} !~ /^(?:text|json)$/) { print STDERR "invalid format '$o{format}'\n"; return 2 }
    if (defined $o{root} && !-d $o{root}) { print STDERR "root '$o{root}' is not a directory\n"; return 2 }
    if (defined $o{sudo_version} && $o{sudo_version} eq 'auto') {
        $o{sudo_version} = detect_sudo_version();
        print STDERR "warning: could not run sudo -V, skipping version checks\n" unless defined $o{sudo_version};
    }
    $o{ignore} = [ map { split /,/ } @ignore ];
    my $ctx = audit(%o);
    if ($ctx->{fatal}) { print STDERR "error: $ctx->{fatal}\n"; return 2 }
    print $o{format} eq 'json' ? render_json($ctx) : render_text($ctx, $o{min_severity});
    return 2 if $ctx->{parse_errors};
    return (grep { $SEV_RANK{ $_->{severity} } >= $SEV_RANK{ $o{fail_on} } } @{ $ctx->{findings} }) ? 1 : 0;
}

# ---------------------------------------------------------------- self test

sub self_test {
    my $fixture = <<'END';
# fixture used by --self-test
Defaults env_reset
Defaults secure_path="/usr/sbin:/usr/bin:/sbin:/bin"
Defaults:hank env_keep += "LD_PRELOAD PYTHONPATH"
User_Alias OPS = olga, oscar : DEVS = dana
Cmnd_Alias EDITORS = /usr/bin/vim, \
                     /usr/bin/nano
Cmnd_Alias PINNED = sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef /usr/bin/uptime
alice ALL = (root) NOPASSWD: /usr/bin/less /var/log/syslog
bob ALL = (ALL) ALL, !/bin/su
carol ALL = (root) /bin/cat /var/log/*
dave ALL = (ALL, !root) /usr/bin/id
OPS ALL = (root) EDITORS
erin ALL = (svc) NOPASSWD: /usr/bin/find
svc ALL = (root) NOPASSWD: /usr/bin/tee
frank ALL = (root) NOPASSWD: /bin/true, PASSWD: /usr/bin/vi
gina ALL = (root
#1001 ALL = (root) /usr/bin/python3 -m http.server
hank ALL = (root) /usr/bin/uptime
ivan ALL = (root) /usr/bin/systemctl restart nginx, /usr/bin/systemctl status nginx
judy ALL = (ALL) NOPASSWD: ALL
judy ALL = (root) NOPASSWD: /usr/bin/vim
kate ALL = (root) SETENV: /usr/sbin/backup
DEVS ALL = (root) PINNED, NOEXEC: /usr/bin/less
lena ALL = (root) /usr/bin/docker ps
mike ALL = (root) /usr/bin/docker *
nina ALL = (root) /usr/bin/python3 tools/rotate.py
END
    my $dir = tempdir('sepa-selftest-XXXXXX', TMPDIR => 1, CLEANUP => 1);
    my $file = "$dir/sudoers";
    open my $fh, '>', $file or die "$!\n";
    print {$fh} $fixture;
    close $fh;
    my $ctx = audit(file => $file, no_fs => 1, hostname => 'test');
    my @f = @{ $ctx->{findings} };
    my $find = sub {
        my (%m) = @_;
        return grep {
            my $f = $_;
            !grep { my $k = $_; my $v = $f->{$k}; $k eq 'targets' ? !grep { $_ eq $m{$k} } @$v : (!defined $v || $v !~ $m{$k}) } keys %m
        } @f;
    };
    my @tests = (
        [ 'pager with pinned args still escapes', sub { $find->(code => qr/^SUDO002$/, principal => qr/^alice$/, severity => qr/^critical$/) } ],
        [ 'negation after ALL is flagged', sub { $find->(code => qr/^SUDO007$/, principal => qr/^bob$/) } ],
        [ 'cat with glob reads any file', sub { $find->(code => qr/^SUDO004$/, principal => qr/^carol$/, severity => qr/^high$/) } ],
        [ 'ALL,!root runas flagged', sub { $find->(code => qr/^SUDO012$/, principal => qr/^dave$/) } ],
        [ 'user alias and continued Cmnd_Alias expand', sub { $find->(code => qr/^SUDO002$/, principal => qr/^oscar$/, command => qr/nano/) } ],
        [ 'two step chain found', sub { $find->(code => qr/^SUDO016$/, principal => qr/^erin$/, command => qr/erin -> svc -> root/) } ],
        [ 'PASSWD tag overrides inherited NOPASSWD', sub { grep { !$_->{nopasswd} } $find->(code => qr/^SUDO002$/, principal => qr/^frank$/) } ],
        [ 'syntax error reported', sub { $find->(code => qr/^SUDO000$/, command => qr/^gina/) } ],
        [ 'uid principal is not a comment', sub { $find->(code => qr/^SUDO021$/, principal => qr/^#1001$/) } ],
        [ 'bound env_keep LD_PRELOAD is critical', sub { $find->(code => qr/^SUDO008$/, severity => qr/^critical$/, detail => qr/for users hank/) } ],
        [ 'systemctl status pages, restart does not', sub { my @s = $find->(code => qr/^SUDO002$/, principal => qr/^ivan$/); @s == 1 && $s[0]{command} =~ /status/ } ],
        [ 'redundant grant downgraded', sub { $find->(code => qr/^SUDO002$/, principal => qr/^judy$/, severity => qr/^info$/) } ],
        [ 'NOPASSWD ALL is high', sub { $find->(code => qr/^SUDO001$/, principal => qr/^judy$/, severity => qr/^high$/) } ],
        [ 'SETENV tag is critical', sub { $find->(code => qr/^SUDO008$/, principal => qr/^kate$/, severity => qr/^critical$/) } ],
        [ 'NOEXEC downgrades pager escape', sub { $find->(code => qr/^SUDO002$/, principal => qr/^dana$/, severity => qr/^high$/) } ],
        [ 'digest alias parses and is quiet', sub { !$find->(principal => qr/^dana$/, command => qr/uptime/) } ],
        [ 'docker with pinned args is quiet', sub { !$find->(principal => qr/^lena$/) } ],
        [ 'docker with glob is critical', sub { $find->(code => qr/^SUDO002$/, principal => qr/^mike$/, severity => qr/^critical$/) } ],
        [ 'relative script path flagged', sub { $find->(code => qr/^SUDO021$/, principal => qr/^nina$/) } ],
        [ 'parse error count', sub { $ctx->{parse_errors} == 1 } ],
        [ 'env_keep LD_PRELOAD gives hank a root path', sub { grep { $_->{principal} eq 'hank' } @{ $ctx->{reachability} } } ],
        [ 'ALL target is reported as root', sub { grep { $_->{principal} eq 'judy' && $_->{path}[-1]{to} eq 'root' } @{ $ctx->{reachability} } } ],
        [ 'reachability lists alice without password', sub { grep { $_->{principal} eq 'alice' && $_->{passwordless} } @{ $ctx->{reachability} } } ],
    );
    my $fail = 0;
    for my $t (@tests) {
        my $ok = eval { $t->[1]->() } ? 1 : 0;
        $fail++ unless $ok;
        printf "%s  %s\n", $ok ? 'ok  ' : 'FAIL', $t->[0];
    }
    printf "%d of %d passed\n", @tests - $fail, scalar @tests;
    return $fail ? 1 : 0;
}

exit main(@ARGV) unless caller;

1;
