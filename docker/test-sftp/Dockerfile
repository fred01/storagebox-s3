# SFTP-сервер только для тестов.
FROM alpine:3.21
RUN apk add --no-cache openssh-server openssh-sftp-server openssh-keygen \
 && adduser -D test && echo 'test:test-password' | chpasswd \
 && ssh-keygen -q -t ed25519 -N '' -f /etc/ssh/ssh_host_ed25519_key \
 && printf 'HostKey /etc/ssh/ssh_host_ed25519_key\nPasswordAuthentication yes\nSubsystem sftp internal-sftp\nMaxStartups 20\n' > /etc/ssh/sshd_config
EXPOSE 22
CMD ["/usr/sbin/sshd", "-D", "-e"]
