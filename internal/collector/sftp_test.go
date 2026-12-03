/*
Copyright 2026. Sveltos SRL. All rights reserved.

This file is part of Sveltos Enterprise. See the LICENSE file at the root
of this repository.
*/

package collector_test

import (
	"crypto/ed25519"
	"crypto/rand"
	"net"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"golang.org/x/crypto/ssh"

	"github.com/projectsveltos/techsupport/internal/collector"
)

func newSSHPublicKey() ssh.PublicKey {
	publicKey, _, err := ed25519.GenerateKey(rand.Reader)
	Expect(err).ToNot(HaveOccurred())

	sshPublicKey, err := ssh.NewPublicKey(publicKey)
	Expect(err).ToNot(HaveOccurred())

	return sshPublicKey
}

var _ = Describe("getHostKeyCallback", func() {
	var remoteAddr net.Addr

	BeforeEach(func() {
		remoteAddr = &net.TCPAddr{IP: net.ParseIP("192.0.2.10"), Port: 22}
	})

	It("accepts the server when the presented key matches the configured host key", func() {
		hostKey := newSSHPublicKey()

		callback := collector.GetHostKeyCallback(hostKey)
		Expect(callback("sftp.example.com:22", remoteAddr, hostKey)).To(Succeed())
	})

	It("rejects the server when the presented key differs from the configured host key", func() {
		configuredKey := newSSHPublicKey()
		presentedKey := newSSHPublicKey()

		callback := collector.GetHostKeyCallback(configuredKey)
		Expect(callback("sftp.example.com:22", remoteAddr, presentedKey)).ToNot(Succeed())
	})

	It("does not verify the server when no host key is configured", func() {
		callback := collector.GetHostKeyCallback(nil)
		Expect(callback("sftp.example.com:22", remoteAddr, newSSHPublicKey())).To(Succeed())
	})
})
