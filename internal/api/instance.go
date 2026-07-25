package api

import (
	"context"
	"time"

	"cloud.google.com/go/longrunning/autogen/longrunningpb"
	"cloud.google.com/go/spanner/admin/instance/apiv1/instancepb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"mini-spanner/internal/raftnode"
	"mini-spanner/internal/store"
)

// ---------------- Instance Configs ----------------

func (s *Server) ListInstanceConfigs(ctx context.Context, req *instancepb.ListInstanceConfigsRequest) (*instancepb.ListInstanceConfigsResponse, error) {
	cfgs := []*instancepb.InstanceConfig{
		{
			Name:        "projects/" + projectName(req.Parent) + "/instanceConfigs/regional-default",
			DisplayName: "Default Regional Config",
			Replicas: []*instancepb.ReplicaInfo{
				{Location: "regional-default", Type: instancepb.ReplicaInfo_READ_WRITE},
			},
		},
	}
	return &instancepb.ListInstanceConfigsResponse{InstanceConfigs: cfgs}, nil
}

func (s *Server) GetInstanceConfig(ctx context.Context, req *instancepb.GetInstanceConfigRequest) (*instancepb.InstanceConfig, error) {
	return &instancepb.InstanceConfig{
		Name:        req.Name,
		DisplayName: "Default Regional Config",
	}, nil
}

// ---------------- Instances ----------------

func (s *Server) ListInstances(ctx context.Context, req *instancepb.ListInstancesRequest) (*instancepb.ListInstancesResponse, error) {
	insts, err := s.store.ListInstances()
	if err != nil {
		return nil, toGRPCError(err)
	}
	var out []*instancepb.Instance
	for _, i := range insts {
		out = append(out, instanceToProto(i))
	}
	return &instancepb.ListInstancesResponse{Instances: out}, nil
}

func (s *Server) GetInstance(ctx context.Context, req *instancepb.GetInstanceRequest) (*instancepb.Instance, error) {
	i, err := s.store.GetInstance(req.Name)
	if err != nil {
		return nil, toGRPCError(err)
	}
	if i == nil {
		return nil, statusNotFoundf("instance %q not found", req.Name)
	}
	return instanceToProto(i), nil
}

func (s *Server) CreateInstance(ctx context.Context, req *instancepb.CreateInstanceRequest) (*longrunningpb.Operation, error) {
	parent := "projects/" + projectName(req.Parent)
	name := parent + "/instances/" + req.GetInstanceId()
	if req.GetInstance() != nil && req.GetInstance().GetName() != "" {
		name = req.GetInstance().GetName()
	}
	displayName := ""
	config := ""
	nodeCount := int32(1)
	if req.GetInstance() != nil {
		displayName = req.GetInstance().GetDisplayName()
		config = req.GetInstance().GetConfig()
		nodeCount = req.GetInstance().GetNodeCount()
	}
	if config == "" {
		config = parent + "/instanceConfigs/regional-default"
	}
	createdAt := time.Now().UTC().Format(time.RFC3339)
	payload := raftnode.CreateInstancePayload{
		Name:        name,
		Config:      config,
		DisplayName: displayName,
		CreatedAt:   createdAt,
	}
	cmd, err := raftnode.EncodeCommand(raftnode.CmdCreateInstance, payload)
	if err != nil {
		return nil, toGRPCError(err)
	}
	if _, err := s.applyRaft(ctx, cmd); err != nil {
		return nil, toGRPCError(err)
	}
	if s.raft == nil {
		if err := s.store.CreateInstance(store.Instance{
			Name: name, Config: config, DisplayName: displayName, CreatedAt: createdAt,
		}); err != nil {
			return nil, toGRPCError(err)
		}
	}
	_ = nodeCount
	inst := &store.Instance{
		Name:        name,
		Config:      config,
		DisplayName: displayName,
		CreatedAt:   createdAt,
	}
	resp := instanceToProto(inst)
	meta := &instancepb.CreateInstanceMetadata{
		Instance:  resp,
		StartTime: timestamppb.Now(),
	}
	op, err := s.makeDoneOp(name, resp, meta)
	if err != nil {
		return nil, toGRPCError(err)
	}
	return op, nil
}

func (s *Server) UpdateInstance(ctx context.Context, req *instancepb.UpdateInstanceRequest) (*longrunningpb.Operation, error) {
	i, err := s.store.GetInstance(req.GetInstance().GetName())
	if err != nil {
		return nil, toGRPCError(err)
	}
	if i == nil {
		return nil, statusNotFoundf("instance %q not found", req.GetInstance().GetName())
	}
	if req.GetInstance().GetDisplayName() != "" {
		i.DisplayName = req.GetInstance().GetDisplayName()
	}
	_ = s.store.CreateInstance(*i)
	resp := instanceToProto(i)
	op, err := s.makeDoneOp(i.Name, resp, &instancepb.UpdateInstanceMetadata{})
	if err != nil {
		return nil, toGRPCError(err)
	}
	return op, nil
}

func (s *Server) DeleteInstance(ctx context.Context, req *instancepb.DeleteInstanceRequest) (*emptypb.Empty, error) {
	cmd, err := raftnode.EncodeCommand(raftnode.CmdDeleteInstance, struct {
		Name string `json:"name"`
	}{Name: req.Name})
	if err != nil {
		return nil, toGRPCError(err)
	}
	if _, err := s.applyRaft(ctx, cmd); err != nil {
		return nil, toGRPCError(err)
	}
	if s.raft == nil {
		if err := s.store.DeleteInstance(req.Name); err != nil {
			return nil, toGRPCError(err)
		}
	}
	return &emptypb.Empty{}, nil
}

func instanceToProto(i *store.Instance) *instancepb.Instance {
	return &instancepb.Instance{
		Name:        i.Name,
		Config:      i.Config,
		DisplayName: i.DisplayName,
		State:       instancepb.Instance_READY,
		NodeCount:   1,
		CreateTime:  parseTs(i.CreatedAt),
	}
}

func parseTs(s string) *timestamppb.Timestamp {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return timestamppb.Now()
	}
	return timestamppb.New(t)
}

func projectName(parent string) string {
	// parent like "projects/P"
	for i := 0; i < len(parent); i++ {
		if parent[i] == '/' {
			return parent[i+1:]
		}
	}
	return parent
}
