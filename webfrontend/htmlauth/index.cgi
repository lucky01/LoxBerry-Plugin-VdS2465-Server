#!/usr/bin/perl
use strict;
use warnings;
use CGI;
use LoxBerry::System;
use LoxBerry::Web;

my $cgi = CGI->new;
LoxBerry::Web::lbheader("VdS 2465 Server", "https://github.com/cruunnerr/ha-vds2465-server", undef);

# Template is plain HTML+JS; read raw bytes to avoid any double encoding.
open(my $fh, '<:raw', "$lbptemplatedir/settings.html") or die "Cannot open template: $!";
local $/;
my $html = <$fh>;
close $fh;
print $html;

LoxBerry::Web::lbfooter();
