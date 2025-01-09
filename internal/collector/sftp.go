/*
Copyright 2024. projectsveltos.io. All rights reserved.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package collector

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/pkg/sftp"
	"golang.org/x/crypto/ssh"

	"github.com/go-logr/logr"

	libsveltosv1beta1 "github.com/projectsveltos/libsveltos/api/v1beta1"
	logs "github.com/projectsveltos/libsveltos/lib/logsettings"
)

type smtpInfo struct {
	host     string
	port     string
	path     string
	user     string
	password string
	key      ssh.PublicKey
	cert     []byte
}

func (c *Collector) deliverToSFTP(ctx context.Context, _ string,
	deliveryMethod *libsveltosv1beta1.DeliveryMethod, compressedFile *os.File, logger logr.Logger) error {

	info, err := c.getSmtpInfo(ctx, deliveryMethod)
	if err != nil {
		return err
	}

	logger.V(logs.LogInfo).Info("upload to sftp")

	config := &ssh.ClientConfig{
		User: info.user,
	}

	if info.key != nil {
		//nolint: gosec // user has the option to pass host key and this won't be used
		config.HostKeyCallback = ssh.InsecureIgnoreHostKey()
	} else {
		config.HostKeyCallback = ssh.FixedHostKey(info.key)
	}

	if info.cert != nil {
		signer, err := ssh.ParsePrivateKey(info.cert)
		if err != nil {
			return fmt.Errorf("failed to parse private key: %w", err)
		}

		config.Auth = []ssh.AuthMethod{
			ssh.PublicKeys(signer),
		}
	} else {
		config.Auth = []ssh.AuthMethod{
			ssh.Password(info.password),
		}
	}

	conn, err := ssh.Dial("tcp", fmt.Sprintf("%s:%s", info.host, info.port), config)
	if err != nil {
		return fmt.Errorf("failed to dial: %w", err)
	}
	defer conn.Close()

	client, err := sftp.NewClient(conn)
	if err != nil {
		return fmt.Errorf("failed to create SFTP client: %w", err)
	}
	defer client.Close()

	destinationPath := fmt.Sprintf("%s/%s",
		info.path, filepath.Base(compressedFile.Name()))

	remoteFile, err := client.Create(destinationPath)
	if err != nil {
		return fmt.Errorf("failed to create remote file: %w", err)
	}
	defer remoteFile.Close()

	// Open the temporary file for reading
	withFileReader := func() (io.Reader, error) {
		var fileContentReader *os.File
		fileContentReader, err = os.Open(compressedFile.Name())
		if err != nil {
			return nil, fmt.Errorf("error opening file: %w", err)
		}

		return fileContentReader, nil
	}

	// Create the attachment object
	fileReader, err := withFileReader()
	if err != nil {
		return err
	}

	written, err := io.Copy(remoteFile, fileReader)
	if err != nil {
		return fmt.Errorf("failed to copy file: %w", err)
	}

	logger.V(logs.LogInfo).Info(fmt.Sprintf("copied %d", written))

	return nil
}

func (c *Collector) getSmtpInfo(ctx context.Context, deliveryMethod *libsveltosv1beta1.DeliveryMethod,
) (*smtpInfo, error) {

	secret, err := c.GetSecret(ctx, deliveryMethod)
	if err != nil {
		return nil, err
	}

	if secret.Data == nil {
		return nil, fmt.Errorf("secret data section is empty")
	}

	host, ok := secret.Data[libsveltosv1beta1.SFTPHost]
	if !ok {
		return nil, fmt.Errorf("secret does not contain host")
	}

	port, ok := secret.Data[libsveltosv1beta1.SFTPPort]
	if !ok {
		return nil, fmt.Errorf("secret does not contain port")
	}

	path, ok := secret.Data[libsveltosv1beta1.SFTPPath]
	if !ok {
		return nil, fmt.Errorf("secret does not contain destination path")
	}

	username, ok := secret.Data[libsveltosv1beta1.SFTPUsername]
	if !ok {
		return nil, fmt.Errorf("secret does not contain username")
	}

	password := ""
	passwordData, ok := secret.Data[libsveltosv1beta1.SFTPPassowrd]
	if ok {
		password = string(passwordData)
	}

	cert := secret.Data[libsveltosv1beta1.SFTPCert]

	if password == "" && cert == nil {
		return nil, fmt.Errorf("either password or cert must be set")
	}

	info := &smtpInfo{
		host:     string(host),
		port:     string(port),
		path:     string(path),
		user:     string(username),
		password: password,
		cert:     cert,
	}

	hostKeyData, ok := secret.Data[libsveltosv1beta1.SFTPHostKey]
	if ok {
		info.key, _, _, _, err = ssh.ParseAuthorizedKey(hostKeyData)
		if err != nil {
			return nil, fmt.Errorf("error parsing %q: %w\n", hostKeyData, err)
		}
	}

	return info, nil
}
