package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"time"
)

// An explicit IP selects HTTPS. In containers only the host owns the
// published IP, so the listener and health probe use different addresses.
type accessConfig struct {
	ip     string
	bridge bool
	bundle string
}

func newAccess(state, ip, bundle string, bridge bool) (accessConfig, error) {
	cfg := accessConfig{ip: ip, bridge: bridge, bundle: bundle}
	if ip == "" {
		if bundle != "" {
			return cfg, errors.New("使用 TLS 证书需指定 DATADECK_BIND_IP")
		}
		return cfg, nil
	}
	addr, err := netip.ParseAddr(ip)
	if err != nil || !addr.Is4() || addr.As4()[0] == 0 || (!addr.IsGlobalUnicast() && !addr.IsLoopback()) || ip == "255.255.255.255" {
		return cfg, errors.New("DATADECK_BIND_IP 需为具体 IPv4 地址，不能使用通配地址或域名")
	}
	if bundle == "" {
		cfg.bundle = state + ".https-" + ip + ".pem"
	}
	return cfg, nil
}
func (c accessConfig) address(port int) string {
	host := c.ip
	if host == "" {
		host = "127.0.0.1"
	}
	if c.bridge {
		host = "0.0.0.0"
	}
	return net.JoinHostPort(host, strconv.Itoa(port))
}
func (c accessConfig) scheme() string {
	if c.ip != "" {
		return "https"
	}
	return "http"
}
func (c accessConfig) allowed(r *http.Request) bool {
	host, port, err := net.SplitHostPort(r.Host)
	if err != nil {
		if c.ip == "" || r.Host != c.ip {
			return false
		}
		host = r.Host
	} else if p, e := strconv.ParseUint(port, 10, 16); e != nil || p == 0 {
		return false
	}
	if c.ip == "" {
		if host != "127.0.0.1" && host != "localhost" {
			return false
		}
	} else if host != c.ip || r.TLS == nil {
		return false
	}
	origins := r.Header.Values("Origin")
	return len(origins) == 0 || len(origins) == 1 && origins[0] == c.scheme()+"://"+r.Host
}

var errBundle = errors.New("HTTPS 证书不可用，请核对证书有效期、IP、私钥及文件权限")

func (c accessConfig) certificate(auto bool) (tls.Certificate, error) {
	st, err := os.Lstat(c.bundle)
	if os.IsNotExist(err) && auto {
		if err = createLocalCertificate(c.bundle, c.ip); err != nil {
			return tls.Certificate{}, errBundle
		}
		st, err = os.Lstat(c.bundle)
	}
	if err != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 {
		return tls.Certificate{}, errBundle
	}
	pair, err := tls.LoadX509KeyPair(c.bundle, c.bundle)
	if err != nil {
		return tls.Certificate{}, errBundle
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil || leaf.VerifyHostname(c.ip) != nil || time.Now().Before(leaf.NotBefore) || time.Now().After(leaf.NotAfter) {
		return tls.Certificate{}, errBundle
	}
	pair.Leaf = leaf
	return pair, nil
}
func createLocalCertificate(path, ip string) error {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return err
	}
	now := time.Now()
	template := &x509.Certificate{
		NotBefore: now.Add(-5 * time.Minute), NotAfter: now.AddDate(1, 0, 0),
		IPAddresses: []net.IP{net.ParseIP(ip)},
		KeyUsage:    x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		return err
	}
	raw, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return err
	}
	if err = os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer file.Close()
	if err = pem.Encode(file, &pem.Block{Type: "CERTIFICATE", Bytes: der}); err != nil {
		return err
	}
	if err = pem.Encode(file, &pem.Block{Type: "PRIVATE KEY", Bytes: raw}); err != nil {
		return err
	}
	return file.Sync()
}
func (c accessConfig) probe(port int) error {
	return c.probePath(port, "/healthz")
}

func (c accessConfig) probePath(port int, path string) error {
	client := &http.Client{Timeout: 3 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	host := "127.0.0.1"
	if c.ip != "" {
		cert, err := c.certificate(false)
		if err != nil {
			return err
		}
		pool := x509.NewCertPool()
		pool.AddCert(cert.Leaf)
		client.Transport = &http.Transport{TLSClientConfig: &tls.Config{ServerName: c.ip, RootCAs: pool, MinVersion: tls.VersionTLS12}}
		if !c.bridge {
			host = c.ip
		}
	}
	defer client.CloseIdleConnections()
	req, err := http.NewRequest("GET", c.scheme()+"://"+net.JoinHostPort(host, strconv.Itoa(port))+path, nil)
	if err != nil {
		return err
	}
	if c.ip != "" {
		req.Host = net.JoinHostPort(c.ip, strconv.Itoa(port))
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		return errors.New("DataDeck 健康检查失败")
	}
	return nil
}
