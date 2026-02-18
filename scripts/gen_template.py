import sys
import os

if len(sys.argv) != 4:
    print("Usage: gen_template.py <input_file> <output_file> <variable_name>")
    sys.exit(1)

input_file = sys.argv[1]
output_file = sys.argv[2]
var_name = sys.argv[3]

with open(input_file, 'r') as f:
    content = f.read()

# Ensure we don't have )RAW" in the content (unlikely for HTML)
if ')RAW"' in content:
    print(f"Error: ')RAW\"' found in {input_file}")
    sys.exit(1)

with open(output_file, 'w') as f:
    # Emit both the string and its size so C++ can use the 4-arg ctemplate API safely
    f.write(f"namespace watzdb {{ namespace templates {{ ")
    f.write(f"const char* {var_name} = R\"RAW(\n")
    f.write(content)
    f.write("\n)RAW\"; ")
    # Use sizeof on the same raw string to ensure compile-time accurate size (minus null terminator)
    f.write(f"constexpr size_t {var_name}_size = sizeof(R\"RAW(\n")
    f.write(content)
    f.write("\n)RAW\") - 1; ")
    f.write("} }\n")
