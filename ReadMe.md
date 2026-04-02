
# Nadia OSC-OSC Bridge

This is project is a bridge to parse and convert conventional single-argument OSC messages (ex: /address/address/address (value)) to complex, multi-argument OSC messages for use with Meyer Sound Nadia and D-Mitri systems. 

### Examples:


- /nadia/set/Input/1/Level        -24.0      ->      /set     'Input 1 Level'     -24.0
- /nadia/set/Bus/1-4/Level    -999.0     ->     /set   'Bus 1-4 Level'     -999.0

- /nadia/setwf/Input/1/Level      0.0  5.0  -10.0   ->      /setwf  "Input 1 Level"  0.0  5.0  -10.0
(wait=0s, fade=5s, target=-10dB)


## To use:

