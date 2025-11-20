import opendaq

# Create a fresh openDAQ™ instance, which acts as the entry point into the application
instance = opendaq.Instance()

device = None
# Find and connect to a simulator device
for device_info in instance.available_devices:
    if device_info.name == 'Reference device simulator':
        device = instance.add_device(device_info.connection_string)
        break
else:
    # Exit if no device is found
    print("Device simulator not found.")
    exit(0)

# Output the name of the added device to confirm connection
print("Successfully connected to:", device.info.name)

# Your code to interact with the device goes here