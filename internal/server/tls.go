package server

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"flag"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

type stringListFlag []string

func (f *stringListFlag) String() string {
	return strings.Join(*f, ",")
}

func (f *stringListFlag) Set(value string) error {
	*f = append(*f, value)
	return nil
}

func runTLSInit(args []string, stdout io.Writer, stderr io.Writer) int {
	flags := flag.NewFlagSet("loadmon-server tls init", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	directory := "tls"
	var extraHosts stringListFlag
	flags.StringVar(&directory, "directory", directory, "TLS output directory")
	flags.Var(&extraHosts, "host", "certificate DNS name or IP address (repeatable)")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = io.WriteString(stdout, usageText)
			return 0
		}
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	if flags.NArg() != 0 || strings.TrimSpace(directory) == "" {
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	hosts, err := normalizeTLSHosts(extraHosts)
	if err != nil {
		return writeCLIError(stderr, "invalid_arguments", 2)
	}
	output, err := initializeLocalTLS(directory, hosts, time.Now().UTC())
	if err != nil {
		if errors.Is(err, errTLSFilesExist) {
			return writeCLIError(stderr, "tls_files_exist", 1)
		}
		return writeCLIError(stderr, "tls_init_failed", 1)
	}
	_ = json.NewEncoder(stdout).Encode(output)
	return 0
}

var errTLSFilesExist = errors.New("tls files exist")

type tlsInitOutput struct {
	Status         string   `json:"status"`
	Directory      string   `json:"directory"`
	CAFile         string   `json:"ca_file"`
	ServerCertFile string   `json:"server_cert_file"`
	ServerKeyFile  string   `json:"server_key_file"`
	Hosts          []string `json:"hosts"`
}

func normalizeTLSHosts(extra []string) ([]string, error) {
	hostSet := map[string]struct{}{
		"localhost": {},
		"127.0.0.1": {},
		"::1":       {},
	}
	for _, rawHost := range extra {
		host := strings.TrimSpace(rawHost)
		if rawHost != host || !validTLSHost(host) {
			return nil, errors.New("invalid tls host")
		}
		hostSet[host] = struct{}{}
	}
	hosts := make([]string, 0, len(hostSet))
	for host := range hostSet {
		hosts = append(hosts, host)
	}
	sort.Strings(hosts)
	return hosts, nil
}

func validTLSHost(host string) bool {
	if host == "" || len(host) > 253 {
		return false
	}
	if net.ParseIP(host) != nil {
		return true
	}
	labels := strings.Split(host, ".")
	for _, label := range labels {
		if label == "" || len(label) > 63 {
			return false
		}
		if label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for index := 0; index < len(label); index++ {
			character := label[index]
			if (character >= 'a' && character <= 'z') ||
				(character >= 'A' && character <= 'Z') ||
				(character >= '0' && character <= '9') ||
				character == '-' {
				continue
			}
			return false
		}
	}
	return true
}

func initializeLocalTLS(
	directory string,
	hosts []string,
	now time.Time,
) (tlsInitOutput, error) {
	absoluteDirectory, err := filepath.Abs(directory)
	if err != nil {
		return tlsInitOutput{}, err
	}
	if err := os.MkdirAll(absoluteDirectory, 0o700); err != nil {
		return tlsInitOutput{}, err
	}
	caCertPath := filepath.Join(absoluteDirectory, "ca.crt")
	caKeyPath := filepath.Join(absoluteDirectory, "ca.key")
	serverCertPath := filepath.Join(absoluteDirectory, "server.crt")
	serverKeyPath := filepath.Join(absoluteDirectory, "server.key")
	allPaths := []string{caCertPath, caKeyPath, serverCertPath, serverKeyPath}
	for _, path := range allPaths {
		if _, err := os.Lstat(path); err == nil {
			return tlsInitOutput{}, errTLSFilesExist
		} else if !errors.Is(err, os.ErrNotExist) {
			return tlsInitOutput{}, err
		}
	}

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tlsInitOutput{}, err
	}
	caSerial, err := randomSerialNumber()
	if err != nil {
		return tlsInitOutput{}, err
	}
	caTemplate := &x509.Certificate{
		SerialNumber:          caSerial,
		Subject:               pkix.Name{CommonName: "Loadmon Local CA"},
		NotBefore:             now.Add(-5 * time.Minute),
		NotAfter:              now.AddDate(10, 0, 0),
		IsCA:                  true,
		BasicConstraintsValid: true,
		MaxPathLen:            0,
		MaxPathLenZero:        true,
		KeyUsage: x509.KeyUsageDigitalSignature |
			x509.KeyUsageCertSign |
			x509.KeyUsageCRLSign,
	}
	caDER, err := x509.CreateCertificate(
		rand.Reader,
		caTemplate,
		caTemplate,
		&caKey.PublicKey,
		caKey,
	)
	if err != nil {
		return tlsInitOutput{}, err
	}

	serverKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return tlsInitOutput{}, err
	}
	serverSerial, err := randomSerialNumber()
	if err != nil {
		return tlsInitOutput{}, err
	}
	var dnsNames []string
	var ipAddresses []net.IP
	for _, host := range hosts {
		if parsed := net.ParseIP(host); parsed != nil {
			ipAddresses = append(ipAddresses, parsed)
		} else {
			dnsNames = append(dnsNames, host)
		}
	}
	serverTemplate := &x509.Certificate{
		SerialNumber:          serverSerial,
		Subject:               pkix.Name{CommonName: "loadmon-server"},
		NotBefore:             now.Add(-5 * time.Minute),
		NotAfter:              now.AddDate(1, 0, 0),
		BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageDigitalSignature |
			x509.KeyUsageKeyEncipherment,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:    dnsNames,
		IPAddresses: ipAddresses,
	}
	serverDER, err := x509.CreateCertificate(
		rand.Reader,
		serverTemplate,
		caTemplate,
		&serverKey.PublicKey,
		caKey,
	)
	if err != nil {
		return tlsInitOutput{}, err
	}

	caKeyDER, err := x509.MarshalPKCS8PrivateKey(caKey)
	if err != nil {
		return tlsInitOutput{}, err
	}
	serverKeyDER, err := x509.MarshalPKCS8PrivateKey(serverKey)
	if err != nil {
		return tlsInitOutput{}, err
	}
	files := []struct {
		path string
		data []byte
		mode os.FileMode
	}{
		{caCertPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o644},
		{caKeyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: caKeyDER}), 0o600},
		{serverCertPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: serverDER}), 0o644},
		{serverKeyPath, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: serverKeyDER}), 0o600},
	}
	created := make([]string, 0, len(files))
	for _, file := range files {
		if err := writeNewPrivateFile(file.path, file.data, file.mode); err != nil {
			for _, path := range created {
				_ = os.Remove(path)
			}
			return tlsInitOutput{}, err
		}
		created = append(created, file.path)
	}
	return tlsInitOutput{
		Status:         "created",
		Directory:      absoluteDirectory,
		CAFile:         caCertPath,
		ServerCertFile: serverCertPath,
		ServerKeyFile:  serverKeyPath,
		Hosts:          append([]string{}, hosts...),
	}, nil
}

func randomSerialNumber() (*big.Int, error) {
	raw := make([]byte, 16)
	if _, err := rand.Read(raw); err != nil {
		return nil, err
	}
	raw[0] &= 0x7f
	serial := new(big.Int).SetBytes(raw)
	if serial.Sign() <= 0 {
		serial.SetInt64(1)
	}
	return serial, nil
}

func writeNewPrivateFile(path string, content []byte, mode os.FileMode) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
	if err != nil {
		if errors.Is(err, os.ErrExist) {
			return errTLSFilesExist
		}
		return err
	}
	if _, err := file.Write(content); err != nil {
		_ = file.Close()
		_ = os.Remove(path)
		return err
	}
	if err := file.Close(); err != nil {
		_ = os.Remove(path)
		return err
	}
	return nil
}
