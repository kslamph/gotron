package p2p

import "github.com/kslamph/gotron/pkg/tron"

// Network describes a TRON network. ID is both the transport HelloMessage
// network_id and the chain HelloMessage version (node.p2p.version).
type Network struct {
	Name    string
	ID      int32
	Genesis tron.BlockID
	Seeds   []string
	// DNSTrees are tree://{pubkey}@{domain} node lists.
	DNSTrees []string
}

func mustBlockID(s string) tron.BlockID {
	id, err := tron.ParseBlockIDHex(s)
	if err != nil {
		panic(err)
	}
	return id
}

// Mainnet returns mainnet parameters (seeds from java-tron config.conf).
func Mainnet() Network {
	return Network{
		Name:    "mainnet",
		ID:      11111,
		Genesis: mustBlockID("00000000000000001ebf88508a03865c71d452e25f4d51194196a1d22b6653dc"),
		Seeds: []string{
			"3.225.171.164:18888", "52.8.46.215:18888", "3.79.71.167:18888", "108.128.110.16:18888",
			"18.133.82.227:18888", "35.180.81.133:18888", "13.210.151.5:18888", "18.231.27.82:18888",
			"3.12.212.122:18888", "52.24.128.7:18888", "15.207.144.3:18888", "3.39.38.55:18888",
			"54.151.226.240:18888", "35.174.93.198:18888", "18.210.241.149:18888", "54.177.115.127:18888",
			"54.254.131.82:18888", "18.167.171.167:18888", "54.167.11.177:18888", "35.74.7.196:18888",
			"52.196.244.176:18888", "54.248.129.19:18888", "43.198.142.160:18888", "3.0.214.7:18888",
			"54.153.59.116:18888", "54.153.94.160:18888", "54.82.161.39:18888", "54.179.207.68:18888",
			"18.142.82.44:18888", "18.163.230.203:18888",
		},
		DNSTrees: []string{"tree://AKMQMNAJJBL73LXWPXDI4I5ZWWIZ4AWO34DWQ636QOBBXNFXH3LQS@main.trondisco.net"},
	}
}

// Nile returns Nile testnet parameters (seeds from the official config-nile.conf).
func Nile() Network {
	return Network{
		Name:    "nile",
		ID:      201910292,
		Genesis: mustBlockID("0000000000000000d698d4192c56cb6be724a558448e2684802de4d6cd8690dc"),
		Seeds: []string{
			"44.236.192.97:18888", "44.236.125.107:18888", "44.232.119.174:18888",
			"52.39.105.180:18888", "54.70.52.47:18888",
		},
	}
}
