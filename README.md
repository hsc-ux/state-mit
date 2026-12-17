# MIT Stata Center — long corridor 100 s slice

This repository contains a helper workflow and the resulting slice of the MIT Stata Center PR2 dataset:

- Bag: `2012-05-02-06-23-02.bag` (Google Drive id `1v8NXTWCKO3xxQ73aERFHGUQbVyR2DEiW`)
- Window: **GT-relative 1210–1310 s** (100 s), covering the 43.8 m straight corridor (GT start 1335965227.896298 s, window abs 1335966437.896298–1335966537.896298 s)
- Full topics kept: `/base_scan`, `/tilt_scan`, `/base_odometry/*`, `/robot_pose_ekf/odom_combined`, `/torso_lift_imu/*`, `/tf`, `/wide_stereo/{left,right}/*`
- GT slice: `gt_2012-05-02-06-23-02_corridor_rel1210-1310.txt` (same format as MIT GT: `timestamp_us,x,y,yaw`)
- Result is published under **Releases** (if the bag is larger than 1.9 GB it is split into `.part00`, `.part01`, …; concatenate them: `cat stata_corridor_100s_full.bag.part* > stata_corridor_100s_full.bag`).

Source dataset: MIT CSAIL Stata Center Data Set (Fallon et al., IJRR 2013), CC BY 3.0.
