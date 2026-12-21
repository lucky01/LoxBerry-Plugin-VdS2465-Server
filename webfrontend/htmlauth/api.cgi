#!/usr/bin/perl
use strict;
use utf8;
use warnings;
use CGI;
use JSON;
use File::Copy qw(move);
use LoxBerry::System;

my $cgi       = CGI->new;
my $action    = $cgi->url_param('action') // $cgi->param('action') // '';
my $cfgfile   = "$lbpconfigdir/vds2465.json";
my $statfile  = "$lbplogdir/status.json";
my $logfile   = "$lbplogdir/vds2465d.log";
my $pidfile   = "$lbplogdir/vds2465d.pid";
my $service   = "$lbpbindir/service.sh";

sub out {
    my ($data, $code) = @_;
    print $cgi->header(-type => 'application/json', -charset => 'utf-8', -status => ($code // 200),
                       -cache_control => 'no-store');
    print encode_json($data);
    exit 0;
}

sub slurp {
    my ($file) = @_;
    open(my $fh, '<:raw', $file) or return undef;
    local $/;
    my $c = <$fh>;
    close $fh;
    return $c;
}

sub is_running {
    my $pid = slurp($pidfile) // '';
    $pid =~ s/\s+//g;
    return 0 unless $pid =~ /^\d+$/ && kill(0, $pid);
    my $cmd = slurp("/proc/$pid/cmdline") // '';
    return $cmd =~ /vds2465d/ ? 1 : 0;
}

sub validate {
    my ($c) = @_;
    my @err;
    my $port = $c->{server}{port} // 0;
    push @err, "Port muss zwischen 1 und 65535 liegen" unless $port =~ /^\d+$/ && $port >= 1 && $port <= 65535;
    my $poll = $c->{server}{polling_interval} // 0;
    push @err, "Polling-Intervall muss zwischen 1 und 600 s liegen" unless $poll =~ /^\d+$/ && $poll >= 1 && $poll <= 600;
    my $bt = $c->{mqtt}{base_topic} // '';
    push @err, "Basis-Topic darf nicht leer sein und keine Wildcards (+ #) enthalten" if $bt !~ /\S/ || $bt =~ /[+#]/;
    my $lx = $c->{loxone} // {};
    for my $k (qw(udp_port rx_port)) {
        my $v = $lx->{$k} // 0;
        push @err, "Loxone: $k muss zwischen 1 und 65535 liegen" unless $v =~ /^\d+$/ && $v >= 1 && $v <= 65535;
    }
    push @err, "Loxone: UDP-Port und Empfangsport dürfen nicht gleich sein"
        if ($lx->{udp_port} // 0) eq ($lx->{rx_port} // 1) && $lx->{rx_enabled};
    push @err, "Loxone: Präfix darf keine Leerzeichen enthalten" if ($lx->{prefix} // 'VDS') =~ /\s/;
    my (%ids, %keys);
    for my $d (@{ $c->{devices} // [] }) {
        my $id = $d->{identnr} // '';
        push @err, "Ungültige Identnummer '$id' (nur Ziffern)" unless $id =~ /^\d+$/;
        push @err, "Identnummer $id doppelt" if $ids{$id}++;
        if ($d->{encrypted}) {
            my $kn = $d->{keynr} // 0;
            push @err, "Gerät $id: Schlüsselnummer muss > 0 sein" unless $kn =~ /^\d+$/ && $kn > 0;
            push @err, "Gerät $id: AES-Key muss aus 32 Hex-Zeichen bestehen" unless ($d->{key} // '') =~ /^[0-9a-fA-F]{32}$/;
            push @err, "Schlüsselnummer $kn mehrfach verwendet" if $keys{$kn}++;
        }
    }
    return @err;
}

if ($action eq 'get_config') {
    my $raw = slurp($cfgfile);
    out({ error => 'config not found' }, 500) unless defined $raw;
    out(decode_json($raw));
}
elsif ($action eq 'save_config') {
    my $body = $cgi->param('POSTDATA');
    out({ ok => 0, errors => ['Kein Inhalt'] }, 400) unless defined $body;
    my $cfg = eval { decode_json($body) };
    out({ ok => 0, errors => ['Ungültiges JSON'] }, 400) unless ref $cfg eq 'HASH';
    my @err = validate($cfg);
    out({ ok => 0, errors => \@err }, 400) if @err;
    my $tmp = "$cfgfile.tmp";
    open(my $fh, '>:raw', $tmp) or out({ ok => 0, errors => ["Schreiben nicht möglich: $!"] }, 500);
    print $fh JSON->new->utf8->pretty->canonical->encode($cfg);
    close $fh;
    chmod 0640, $tmp;
    move($tmp, $cfgfile) or out({ ok => 0, errors => ["Speichern fehlgeschlagen: $!"] }, 500);
    out({ ok => 1 });
}
elsif ($action eq 'miniservers') {
    my $raw = slurp("$lbhomedir/config/system/general.json");
    my $g = $raw ? (eval { decode_json($raw) } // {}) : {};
    my $ms = $g->{Miniserver} // {};
    my @list;
    if (ref $ms eq 'HASH') {
        for my $id (sort { $a <=> $b } grep { /^\d+$/ } keys %$ms) {
            my $e = $ms->{$id} // {};
            push @list, { id => $id + 0, name => ($e->{Name} // "Miniserver $id"),
                          ip => ($e->{Ipaddress} // $e->{IPAddress} // '') };
        }
    }
    out({ miniservers => \@list });
}
elsif ($action eq 'status') {
    my $raw = slurp($statfile);
    my $st = $raw ? (eval { decode_json($raw) } // {}) : {};
    $st->{running} = is_running() ? JSON::true : JSON::false;
    $st->{now} = time;
    out($st);
}
elsif ($action =~ /^(start|stop|restart)$/) {
    my $res = `$service $action 2>&1`;
    out({ ok => 1, output => $res, running => (is_running() ? JSON::true : JSON::false) });
}
elsif ($action eq 'log') {
    my $log = slurp($logfile) // '';
    my @lines = split /\n/, $log;
    @lines = @lines[-200 .. -1] if @lines > 200;
    out({ log => join("\n", @lines) });
}
else {
    out({ error => 'unknown action' }, 400);
}
