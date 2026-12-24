package etcdnode

import (
	"context"
	"fmt"

	"go.etcd.io/etcd/api/v3/authpb"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
	"go.etcd.io/etcd/server/v3/etcdserver"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"github.com/zlinksystems/zlink/framework/location-server/internal/config"
)

const applicationRole = "zlink-location"

func configureAuth(ctx context.Context, etcd *etcdserver.EtcdServer, cfg *config.Config, log *zap.Logger) error {
	auth := etcd.AuthStore()
	if auth.IsAuthEnabled() {
		if _, err := etcd.AuthDisable(auth.WithRoot(ctx), &pb.AuthDisableRequest{}); err != nil {
			return fmt.Errorf("disable authentication: %w", err)
		}
	}
	if cfg.Credentials == nil {
		return nil
	}

	// All changes go through Raft. The listener is gated, so a restart can rebuild
	// this state even if the previous process stopped after any single change.
	users, err := etcd.UserList(ctx, &pb.AuthUserListRequest{})
	if err != nil {
		return fmt.Errorf("list users: %w", err)
	}
	for _, name := range users.Users {
		if _, err := etcd.UserDelete(ctx, &pb.AuthUserDeleteRequest{Name: name}); err != nil {
			return fmt.Errorf("delete a previous user: %w", err)
		}
	}
	roles, err := etcd.RoleList(ctx, &pb.AuthRoleListRequest{})
	if err != nil {
		return fmt.Errorf("list roles: %w", err)
	}
	for _, role := range roles.Roles {
		if role == applicationRole {
			if _, err := etcd.RoleDelete(ctx, &pb.AuthRoleDeleteRequest{Role: role}); err != nil {
				return fmt.Errorf("delete the previous application role: %w", err)
			}
		}
	}

	if _, err := etcd.UserAdd(ctx, &pb.AuthUserAddRequest{Name: "root", Options: &authpb.UserAddOptions{NoPassword: true}}); err != nil {
		return fmt.Errorf("create the root user: %w", err)
	}
	if _, err := etcd.UserGrantRole(ctx, &pb.AuthUserGrantRoleRequest{User: "root", Role: "root"}); err != nil {
		return fmt.Errorf("assign the root role: %w", err)
	}
	if _, err := etcd.RoleAdd(ctx, &pb.AuthRoleAddRequest{Name: applicationRole}); err != nil {
		return fmt.Errorf("create the application role: %w", err)
	}
	prefix := config.NamespacePrefix(cfg.Namespace)
	permission := &authpb.Permission{
		PermType: authpb.READWRITE,
		Key:      []byte(prefix),
		RangeEnd: []byte(clientv3.GetPrefixRangeEnd(prefix)),
	}
	if _, err := etcd.RoleGrantPermission(ctx, &pb.AuthRoleGrantPermissionRequest{Name: applicationRole, Perm: permission}); err != nil {
		return fmt.Errorf("grant access to the namespace: %w", err)
	}
	log.Info("namespace permission is set, creating the application user")
	user := cfg.Credentials.Username
	if _, err := etcd.UserAdd(ctx, &pb.AuthUserAddRequest{Name: user, Password: cfg.Credentials.Password}); err != nil {
		return fmt.Errorf("create the application user: %w", err)
	}
	if _, err := etcd.UserGrantRole(ctx, &pb.AuthUserGrantRoleRequest{User: user, Role: applicationRole}); err != nil {
		return fmt.Errorf("assign the application role: %w", err)
	}
	if _, err := etcd.AuthEnable(ctx, &pb.AuthEnableRequest{}); err != nil {
		return fmt.Errorf("enable authentication: %w", err)
	}
	return nil
}

// passwordAccess keeps the certificate check at the TLS layer. Etcd receives the
// token from Authenticate without treating a certificate common name as a username.
func passwordAccess(settings *embed.Config) {
	settings.GRPCAdditionalServerOptions = append(settings.GRPCAdditionalServerOptions,
		grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
			switch info.FullMethod {
			case "/etcdserverpb.Auth/Authenticate", "/etcdserverpb.KV/Range",
				"/etcdserverpb.KV/Put", "/etcdserverpb.KV/DeleteRange", "/etcdserverpb.KV/Txn":
				if remote, ok := peer.FromContext(ctx); ok {
					transport := *remote
					transport.AuthInfo = nil
					ctx = peer.NewContext(ctx, &transport)
				}
				return next(ctx, req)
			default:
				return nil, status.Error(codes.PermissionDenied, "RPC is unavailable to the application account")
			}
		}),
		grpc.ChainStreamInterceptor(func(any, grpc.ServerStream, *grpc.StreamServerInfo, grpc.StreamHandler) error {
			return status.Error(codes.PermissionDenied, "streaming RPC is unavailable to the application account")
		}),
	)
}
