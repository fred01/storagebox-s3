# SFTP server for tests only. The user `plain` sees a server without `copy-data`.
FROM alpine:3.21
RUN apk add --no-cache openssh-server openssh-sftp-server openssh-keygen \
 && adduser -D test && echo 'test:test-password' | chpasswd \
 && adduser -D plain && echo 'plain:test-password' | chpasswd \
 && ssh-keygen -q -t ed25519 -N '' -f /etc/ssh/ssh_host_ed25519_key \
 && printf 'HostKey /etc/ssh/ssh_host_ed25519_key\nPasswordAuthentication yes\nSubsystem sftp internal-sftp\nMaxStartups 20\nMatch User plain\nForceCommand internal-sftp -P copy-data\n' > /etc/ssh/sshd_config
EXPOSE 22
CMD ["/usr/sbin/sshd", "-D", "-e"]
