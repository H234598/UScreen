Name:           uscreen
Version:        1.2.15
Release:        1%{?dist}
Summary:        Android tablet as a USB second display and graphics tablet
License:        MIT
URL:            https://github.com/majmichu1/UScreen
Source0:        uscreen-%{version}-linux-x86_64.tar.gz
BuildArch:      x86_64
%if 0%{?with_native_backend}
BuildRequires:  binutils
%endif
Requires:       ffmpeg android-tools
# The helper ships with its own libevdi next to it (LGPL, $ORIGIN rpath), so
# only the kernel module is needed from the system. That is packaged on
# openSUSE (evdi) and not on Fedora at all, hence Recommends rather than
# Requires: the package must still install on Fedora, where evdi is built from
# source.
Recommends:     evdi
Recommends:     /usr/bin/pw-cat, /usr/bin/pw-cli
Recommends:     %{_libdir}/pipewire-0.3/libpipewire-module-combine-stream.so

%description
Turns an Android tablet into a low-latency second monitor for a KDE Wayland
desktop over USB, with touch and stylus forwarded back. Can also act as a
plain graphics tablet for the host's own screen.

%prep
%setup -q -n uscreen-%{version}

%install
%if 0%{?with_native_backend}
if ! daemon_libraries=$(readelf -d bin/uscreen); then
    echo "Could not read the UScreen daemon's ELF dynamic section" >&2
    exit 1
fi
if ! printf '%s\n' "$daemon_libraries" | grep -E '\(NEEDED\).*libavcodec\.so' >/dev/null; then
    echo "with_native_backend requires a UScreen daemon built with inproc-encoder" >&2
    exit 1
fi
install -d "%{buildroot}%{_userunitdir}/uscreen.service.d"
cat > "%{buildroot}%{_userunitdir}/uscreen.service.d/30-native-encoder.conf" <<'EOF'
[Service]
Environment=USCREEN_ENCODER_BACKEND=auto
EOF
%endif
install -Dm755 bin/uscreen          %{buildroot}%{_bindir}/uscreen
install -Dm755 bin/uscreen-gui      %{buildroot}%{_bindir}/uscreen-gui
install -Dm755 bin/uscreen-speaker-capture %{buildroot}%{_bindir}/uscreen-speaker-capture
install -Dm755 bin/evdi_helper      %{buildroot}%{_libdir}/uscreen/evdi_helper
%if 0%{?with_native_preview}
install -Dm755 bin/uscreen-preview-encoder %{buildroot}%{_libdir}/uscreen/uscreen-preview-encoder
%endif
install -Dm755 bin/libevdi.so.1.15.0 %{buildroot}%{_libdir}/uscreen/libevdi.so.1.15.0
ln -sf libevdi.so.1.15.0            %{buildroot}%{_libdir}/uscreen/libevdi.so.1
install -Dm644 scripts/uscreen.desktop %{buildroot}%{_datadir}/applications/uscreen.desktop
install -Dm644 packaging/icons/uscreen.svg     %{buildroot}%{_datadir}/icons/hicolor/scalable/apps/uscreen.svg
install -Dm644 packaging/icons/uscreen-pen.svg %{buildroot}%{_datadir}/icons/hicolor/scalable/apps/uscreen-pen.svg
install -Dm644 packaging/uscreen.service %{buildroot}%{_userunitdir}/uscreen.service
install -Dm644 packaging/uscreen-evdi.conf    %{buildroot}%{_modprobedir}/uscreen-evdi.conf
install -Dm644 packaging/uscreen-modules.conf %{buildroot}%{_modulesloaddir}/uscreen.conf
install -Dm644 packaging/60-uscreen-uinput.rules %{buildroot}%{_udevrulesdir}/60-uscreen-uinput.rules

%post
# Leave an active display driver attached during package upgrades.
modprobe evdi 2>/dev/null || true
# Icon caches go by directory mtime; touch the theme so menus pick the
# icon up without a logout.
touch /usr/share/icons/hicolor 2>/dev/null || true
command -v gtk-update-icon-cache >/dev/null 2>&1 && gtk-update-icon-cache -q -t /usr/share/icons/hicolor 2>/dev/null || true
modprobe uinput 2>/dev/null || true
udevadm control --reload 2>/dev/null || true
udevadm trigger --name-match=uinput 2>/dev/null || true

%files
%{_bindir}/uscreen
%{_bindir}/uscreen-gui
%{_bindir}/uscreen-speaker-capture
%{_libdir}/uscreen/evdi_helper
%if 0%{?with_native_preview}
%{_libdir}/uscreen/uscreen-preview-encoder
%endif
%{_libdir}/uscreen/libevdi.so.1
%{_libdir}/uscreen/libevdi.so.1.15.0
%{_datadir}/applications/uscreen.desktop
%{_datadir}/icons/hicolor/scalable/apps/uscreen.svg
%{_datadir}/icons/hicolor/scalable/apps/uscreen-pen.svg
%{_userunitdir}/uscreen.service
%if 0%{?with_native_backend}
%dir %{_userunitdir}/uscreen.service.d
%{_userunitdir}/uscreen.service.d/30-native-encoder.conf
%endif
%{_modprobedir}/uscreen-evdi.conf
%{_modulesloaddir}/uscreen.conf
%{_udevrulesdir}/60-uscreen-uinput.rules
