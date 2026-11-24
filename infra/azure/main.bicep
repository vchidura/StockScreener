@description('Prefix used for Azure resource names.')
@minLength(3)
@maxLength(40)
param resourcePrefix string = 'alphaprocreener-dev'

@description('Azure region for the development deployment.')
param location string = resourceGroup().location

@description('Availability zone shared by the VM, public IP, and data disk.')
@allowed([
  '1'
  '2'
  '3'
])
param availabilityZone string = '1'

@description('Approved VM size. D8as v5 is retained only for SCSI rollback.')
@allowed([
  'Standard_F8as_v7'
  'Standard_D8as_v5'
])
param vmSize string = 'Standard_F8as_v7'

@description('Linux administrator username.')
param adminUsername string = 'azuredev'

@description('Dedicated SSH public key.')
param adminSshPublicKey string

@description('Operator IPv4 CIDR permitted to use SSH.')
param sshSourceCidr string

@description('Premium SSD v2 capacity in GiB.')
@minValue(256)
@maxValue(2048)
param dataDiskSizeGiB int = 512

@description('Premium SSD v2 provisioned IOPS.')
@minValue(3000)
@maxValue(12800)
param dataDiskIops int = 6000

@description('Premium SSD v2 provisioned throughput in MB/s.')
@minValue(125)
@maxValue(200)
param dataDiskThroughputMBps int = 200

@description('Daily VM auto-shutdown time in HHmm for the configured Eastern time zone.')
param autoShutdownLocalTime string = '1730'

var vmName = 'vm-${resourcePrefix}'
var nsgName = 'nsg-${resourcePrefix}'
var vnetName = 'vnet-${resourcePrefix}'
var publicIpName = 'pip-${resourcePrefix}'
var nicName = 'nic-${resourcePrefix}'
var dataDiskName = 'disk-${resourcePrefix}-data'
var privateIpAddress = '10.42.1.4'
var dnsLabel = toLower(replace(resourcePrefix, '-', ''))
var cloudflareIpv4Prefixes = [
  '173.245.48.0/20'
  '103.21.244.0/22'
  '103.22.200.0/22'
  '103.31.4.0/22'
  '141.101.64.0/18'
  '108.162.192.0/18'
  '190.93.240.0/20'
  '188.114.96.0/20'
  '197.234.240.0/22'
  '198.41.128.0/17'
  '162.158.0.0/15'
  '104.16.0.0/13'
  '104.24.0.0/14'
  '172.64.0.0/13'
  '131.0.72.0/22'
]
var bootstrapScript = replace(
  replace(loadTextContent('bootstrap-host.sh'), '__ADMIN_USERNAME__', adminUsername),
  '__PRIVATE_IP__',
  privateIpAddress
)
var commonTags = {
  application: 'AlphaProcreener'
  environment: 'development'
  owner: 'Visual Studio Enterprise Subscription'
  workload: 'advanced-realtime-v3'
  schedule: 'XNYS-market-hours'
}

resource nsg 'Microsoft.Network/networkSecurityGroups@2024-05-01' = {
  name: nsgName
  location: location
  tags: commonTags
  properties: {
    securityRules: [
      {
        name: 'AllowSshFromOperator'
        properties: {
          priority: 100
          access: 'Allow'
          direction: 'Inbound'
          protocol: 'Tcp'
          sourcePortRange: '*'
          destinationPortRange: '22'
          sourceAddressPrefix: sshSourceCidr
          destinationAddressPrefix: '*'
        }
      }
      {
        name: 'AllowWebFromCloudflare'
        properties: {
          priority: 110
          access: 'Allow'
          direction: 'Inbound'
          protocol: 'Tcp'
          sourcePortRange: '*'
          destinationPortRanges: [
            '80'
            '443'
          ]
          sourceAddressPrefixes: cloudflareIpv4Prefixes
          destinationAddressPrefix: '*'
        }
      }
    ]
  }
}

resource vnet 'Microsoft.Network/virtualNetworks@2024-05-01' = {
  name: vnetName
  location: location
  tags: commonTags
  properties: {
    addressSpace: {
      addressPrefixes: [
        '10.42.0.0/16'
      ]
    }
  }
}

resource subnet 'Microsoft.Network/virtualNetworks/subnets@2024-05-01' = {
  parent: vnet
  name: 'runtime'
  properties: {
    addressPrefix: '10.42.1.0/24'
    networkSecurityGroup: {
      id: nsg.id
    }
  }
}

resource publicIp 'Microsoft.Network/publicIPAddresses@2024-05-01' = {
  name: publicIpName
  location: location
  zones: [
    availabilityZone
  ]
  tags: commonTags
  sku: {
    name: 'Standard'
    tier: 'Regional'
  }
  properties: {
    publicIPAllocationMethod: 'Static'
    publicIPAddressVersion: 'IPv4'
    dnsSettings: {
      domainNameLabel: dnsLabel
    }
  }
}

resource nic 'Microsoft.Network/networkInterfaces@2024-05-01' = {
  name: nicName
  location: location
  tags: commonTags
  properties: {
    enableAcceleratedNetworking: true
    ipConfigurations: [
      {
        name: 'primary'
        properties: {
          privateIPAllocationMethod: 'Static'
          privateIPAddress: privateIpAddress
          subnet: {
            id: subnet.id
          }
          publicIPAddress: {
            id: publicIp.id
          }
        }
      }
    ]
  }
}

resource dataDisk 'Microsoft.Compute/disks@2024-03-02' = {
  name: dataDiskName
  location: location
  zones: [
    availabilityZone
  ]
  tags: commonTags
  sku: {
    name: 'PremiumV2_LRS'
  }
  properties: {
    creationData: {
      createOption: 'Empty'
    }
    diskSizeGB: dataDiskSizeGiB
    diskIOPSReadWrite: dataDiskIops
    diskMBpsReadWrite: dataDiskThroughputMBps
    networkAccessPolicy: 'DenyAll'
    publicNetworkAccess: 'Disabled'
    encryption: {
      type: 'EncryptionAtRestWithPlatformKey'
    }
  }
}

resource vm 'Microsoft.Compute/virtualMachines@2024-07-01' = {
  name: vmName
  location: location
  zones: [
    availabilityZone
  ]
  tags: commonTags
  identity: {
    type: 'SystemAssigned'
  }
  properties: {
    hardwareProfile: {
      vmSize: vmSize
    }
    securityProfile: {
      securityType: 'TrustedLaunch'
      uefiSettings: {
        secureBootEnabled: true
        vTpmEnabled: true
      }
    }
    osProfile: {
      computerName: vmName
      adminUsername: adminUsername
      customData: base64(bootstrapScript)
      linuxConfiguration: {
        disablePasswordAuthentication: true
        provisionVMAgent: true
        patchSettings: {
          patchMode: 'ImageDefault'
        }
        ssh: {
          publicKeys: [
            {
              path: '/home/${adminUsername}/.ssh/authorized_keys'
              keyData: adminSshPublicKey
            }
          ]
        }
      }
    }
    storageProfile: {
      diskControllerType: 'NVMe'
      imageReference: {
        publisher: 'Canonical'
        offer: 'ubuntu-24_04-lts'
        sku: 'server'
        version: 'latest'
      }
      osDisk: {
        name: 'disk-${resourcePrefix}-os'
        createOption: 'FromImage'
        diskSizeGB: 128
        caching: 'ReadWrite'
        deleteOption: 'Delete'
        managedDisk: {
          storageAccountType: 'Premium_LRS'
        }
      }
      dataDisks: [
        {
          lun: 0
          name: dataDisk.name
          createOption: 'Attach'
          diskSizeGB: dataDiskSizeGiB
          caching: 'None'
          deleteOption: 'Detach'
          managedDisk: {
            id: dataDisk.id
            storageAccountType: 'PremiumV2_LRS'
          }
        }
      ]
    }
    networkProfile: {
      networkInterfaces: [
        {
          id: nic.id
          properties: {
            primary: true
          }
        }
      ]
    }
    diagnosticsProfile: {
      bootDiagnostics: {
        enabled: true
      }
    }
  }
}

resource autoShutdown 'Microsoft.DevTestLab/schedules@2018-09-15' = {
  name: 'shutdown-computevm-${vm.name}'
  location: location
  tags: commonTags
  properties: {
    status: 'Enabled'
    taskType: 'ComputeVmShutdownTask'
    dailyRecurrence: {
      time: autoShutdownLocalTime
    }
    timeZoneId: 'Eastern Standard Time'
    targetResourceId: vm.id
    notificationSettings: {
      status: 'Disabled'
    }
  }
}

output vmName string = vm.name
output vmSize string = vm.properties.hardwareProfile.vmSize
output principalId string = vm.identity.principalId
output privateIpAddress string = privateIpAddress
output publicIpAddress string = publicIp.properties.ipAddress
output azureDnsName string = publicIp.properties.dnsSettings.fqdn
output dataDiskName string = dataDisk.name
