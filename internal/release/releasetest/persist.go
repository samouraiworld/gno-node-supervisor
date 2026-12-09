package releasetest

import (
	"crypto/ecdsa"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// Files SaveCA writes and LoadSigner reads, in their directory.
const (
	CACertFile = "ca.pem"
	CAKeyFile  = "ca.key"
)

// SaveCA writes the authority's certificate and private key as PEM files
// (CACertFile, CAKeyFile) into dir, readable by the owner only, so that a
// devnet can keep signing with the same trusted root across commands.
func (s *Signer) SaveCA(dir string) error {
	keyDER, err := x509.MarshalECPrivateKey(s.caKey)
	if err != nil {
		return err
	}
	files := []struct {
		name, typ string
		der       []byte
	}{
		{CACertFile, "CERTIFICATE", s.ca.Raw},
		{CAKeyFile, "EC PRIVATE KEY", keyDER},
	}
	for _, f := range files {
		data := pem.EncodeToMemory(&pem.Block{Type: f.typ, Bytes: f.der})
		if err := os.WriteFile(filepath.Join(dir, f.name), data, 0o600); err != nil {
			return err
		}
	}
	return nil
}

// LoadSigner reads an authority SaveCA wrote into dir.
func LoadSigner(dir string) (*Signer, error) {
	certDER, err := readPEM(filepath.Join(dir, CACertFile), "CERTIFICATE")
	if err != nil {
		return nil, err
	}
	keyDER, err := readPEM(filepath.Join(dir, CAKeyFile), "EC PRIVATE KEY")
	if err != nil {
		return nil, err
	}
	ca, err := x509.ParseCertificate(certDER)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", CACertFile, err)
	}
	key, err := x509.ParseECPrivateKey(keyDER)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", CAKeyFile, err)
	}
	pub, ok := ca.PublicKey.(*ecdsa.PublicKey)
	if !ok || !pub.Equal(&key.PublicKey) {
		return nil, errors.New("the CA key does not match the CA certificate")
	}
	return &Signer{ca: ca, caKey: key}, nil
}

func readPEM(path, typ string) ([]byte, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	b, _ := pem.Decode(data)
	if b == nil || b.Type != typ {
		return nil, fmt.Errorf("%s: no %s PEM block", path, typ)
	}
	return b.Bytes, nil
}
