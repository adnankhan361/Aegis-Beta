package com.chatflow.app.ble

import android.annotation.SuppressLint
import android.bluetooth.BluetoothDevice
import android.bluetooth.BluetoothGatt
import android.bluetooth.BluetoothGattCallback
import android.bluetooth.BluetoothGattCharacteristic
import android.bluetooth.BluetoothGattDescriptor
import android.bluetooth.BluetoothProfile
import android.content.Context
import android.os.Build
import android.util.Log
import java.util.ArrayDeque
import java.util.concurrent.ConcurrentHashMap

/**
 * Maintains outbound BLE GATT client connections to discovered mesh peers.
 *
 * Packets are split into MTU-sized characteristic writes. The GATT server
 * buffers those writes and dispatches the packet when it can be decoded.
 */
class BleClientPool(
    private val context: Context,
    private val onPacketIn: (ByteArray, BluetoothDevice) -> Unit,
    private val onConnected: (BluetoothDevice) -> Unit,
    private val onDisconnected: () -> Unit
) {
    private val tag = "ChatFlow/GattClient"
    private val connections = ConcurrentHashMap<String, Connection>()

    private class Connection(
        val device: BluetoothDevice,
        val gatt: BluetoothGatt
    ) {
        var characteristic: BluetoothGattCharacteristic? = null
        var mtu: Int = 23
        var connected: Boolean = false
        var writing: Boolean = false
        val pendingWrites = ArrayDeque<ByteArray>()
    }

    @SuppressLint("MissingPermission")
    fun connect(device: BluetoothDevice) {
        val address = device.address ?: return
        if (connections.containsKey(address)) return

        try {
            val gatt = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.M) {
                device.connectGatt(context, false, callback, BluetoothDevice.TRANSPORT_LE)
            } else {
                device.connectGatt(context, false, callback)
            }
            if (gatt != null) {
                connections[address] = Connection(device, gatt)
                Log.d(tag, "Connecting to $address")
            } else {
                Log.w(tag, "connectGatt returned null for $address")
            }
        } catch (e: SecurityException) {
            Log.w(tag, "Bluetooth connect permission missing", e)
        } catch (e: Exception) {
            Log.w(tag, "Could not connect to $address", e)
        }
    }

    fun isConnected(device: BluetoothDevice): Boolean =
        connections[device.address]?.connected == true

    fun connectedCount(): Int = connections.values.count { it.connected }

    /** Queue a packet for every connected peer. */
    fun send(data: ByteArray) {
        connections.values.filter { it.connected }.forEach { connection ->
            synchronized(connection) {
                val chunkSize = (connection.mtu - 3).coerceAtLeast(20)
                var offset = 0
                while (offset < data.size) {
                    val end = minOf(offset + chunkSize, data.size)
                    connection.pendingWrites.addLast(data.copyOfRange(offset, end))
                    offset = end
                }
                writeNext(connection)
            }
        }
    }

    @SuppressLint("MissingPermission")
    fun disconnectAll() {
        connections.values.toList().forEach { connection ->
            try {
                connection.gatt.disconnect()
                connection.gatt.close()
            } catch (_: Exception) {
            }
        }
        connections.clear()
    }

    private val callback = object : BluetoothGattCallback() {
        @SuppressLint("MissingPermission")
        override fun onConnectionStateChange(gatt: BluetoothGatt, status: Int, newState: Int) {
            val connection = connections[gatt.device.address]
            if (connection == null) {
                try { gatt.close() } catch (_: Exception) {}
                return
            }

            if (status != BluetoothGatt.GATT_SUCCESS || newState == BluetoothProfile.STATE_DISCONNECTED) {
                val wasConnected = connection.connected
                connections.remove(gatt.device.address)
                try { gatt.close() } catch (_: Exception) {}
                if (wasConnected) onDisconnected()
                Log.d(tag, "Disconnected from ${gatt.device.address} status=$status")
                return
            }

            if (newState == BluetoothProfile.STATE_CONNECTED) {
                Log.d(tag, "Connected; requesting MTU from ${gatt.device.address}")
                val requested = try { gatt.requestMtu(517) } catch (_: Exception) { false }
                if (!requested) gatt.discoverServices()
            }
        }

        @SuppressLint("MissingPermission")
        override fun onMtuChanged(gatt: BluetoothGatt, mtu: Int, status: Int) {
            val connection = connections[gatt.device.address] ?: return
            connection.mtu = if (status == BluetoothGatt.GATT_SUCCESS) mtu else 23
            gatt.discoverServices()
        }

        @SuppressLint("MissingPermission")
        override fun onServicesDiscovered(gatt: BluetoothGatt, status: Int) {
            val connection = connections[gatt.device.address] ?: return
            if (status != BluetoothGatt.GATT_SUCCESS) {
                Log.w(tag, "Service discovery failed: $status")
                disconnect(gatt.device.address)
                return
            }

            val service = gatt.getService(BleConstants.SERVICE_UUID)
            val characteristic = service?.getCharacteristic(BleConstants.CHARACTERISTIC_UUID)
            if (characteristic == null) {
                Log.w(tag, "Mesh GATT characteristic not found")
                disconnect(gatt.device.address)
                return
            }

            connection.characteristic = characteristic
            val notificationsEnabled = gatt.setCharacteristicNotification(characteristic, true)
            val cccd = characteristic.getDescriptor(BleConstants.CCCD_UUID)
            if (!notificationsEnabled || cccd == null) {
                Log.w(tag, "Could not enable peer notifications")
                disconnect(gatt.device.address)
                return
            }

            val result = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
                gatt.writeDescriptor(cccd, BluetoothGattDescriptor.ENABLE_NOTIFICATION_VALUE)
            } else {
                @Suppress("DEPRECATION")
                cccd.value = BluetoothGattDescriptor.ENABLE_NOTIFICATION_VALUE
                @Suppress("DEPRECATION")
                if (gatt.writeDescriptor(cccd)) BluetoothGatt.GATT_SUCCESS else BluetoothGatt.GATT_FAILURE
            }
            if (result != BluetoothGatt.GATT_SUCCESS) {
                Log.w(tag, "CCCD write could not be started: $result")
                disconnect(gatt.device.address)
            }
        }

        override fun onDescriptorWrite(
            gatt: BluetoothGatt,
            descriptor: BluetoothGattDescriptor,
            status: Int
        ) {
            if (descriptor.uuid != BleConstants.CCCD_UUID) return
            val connection = connections[gatt.device.address] ?: return
            if (status == BluetoothGatt.GATT_SUCCESS && !connection.connected) {
                connection.connected = true
                Log.i(tag, "Mesh link ready to ${gatt.device.address}")
                onConnected(gatt.device)
            } else if (status != BluetoothGatt.GATT_SUCCESS) {
                Log.w(tag, "Notification subscription failed: $status")
                disconnect(gatt.device.address)
            }
        }

        @Deprecated("Deprecated by Android API 33")
        override fun onCharacteristicChanged(
            gatt: BluetoothGatt,
            characteristic: BluetoothGattCharacteristic
        ) {
            if (characteristic.uuid == BleConstants.CHARACTERISTIC_UUID) {
                characteristic.value?.let { onPacketIn(it, gatt.device) }
            }
        }

        override fun onCharacteristicChanged(
            gatt: BluetoothGatt,
            characteristic: BluetoothGattCharacteristic,
            value: ByteArray
        ) {
            if (characteristic.uuid == BleConstants.CHARACTERISTIC_UUID) {
                onPacketIn(value, gatt.device)
            }
        }

        override fun onCharacteristicWrite(
            gatt: BluetoothGatt,
            characteristic: BluetoothGattCharacteristic,
            status: Int
        ) {
            val connection = connections[gatt.device.address] ?: return
            synchronized(connection) {
                connection.writing = false
                if (status != BluetoothGatt.GATT_SUCCESS) {
                    Log.w(tag, "Packet chunk write failed: $status")
                    connection.pendingWrites.clear()
                    return
                }
                writeNext(connection)
            }
        }
    }

    @SuppressLint("MissingPermission")
    private fun writeNext(connection: Connection) {
        if (connection.writing || connection.pendingWrites.isEmpty()) return
        val characteristic = connection.characteristic ?: return
        val chunk = connection.pendingWrites.removeFirst()
        connection.writing = true

        val result = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            connection.gatt.writeCharacteristic(
                characteristic,
                chunk,
                BluetoothGattCharacteristic.WRITE_TYPE_DEFAULT
            )
        } else {
            @Suppress("DEPRECATION")
            characteristic.writeType = BluetoothGattCharacteristic.WRITE_TYPE_DEFAULT
            @Suppress("DEPRECATION")
            characteristic.value = chunk
            @Suppress("DEPRECATION")
            if (connection.gatt.writeCharacteristic(characteristic)) {
                BluetoothGatt.GATT_SUCCESS
            } else {
                BluetoothGatt.GATT_FAILURE
            }
        }

        if (result != BluetoothGatt.GATT_SUCCESS) {
            connection.writing = false
            Log.w(tag, "Could not start characteristic write: $result")
        }
    }

    @SuppressLint("MissingPermission")
    private fun disconnect(address: String) {
        val connection = connections.remove(address) ?: return
        try {
            connection.gatt.disconnect()
            connection.gatt.close()
        } catch (_: Exception) {
        }
        if (connection.connected) onDisconnected()
    }
}
